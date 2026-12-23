//! Process resource-limit helpers for `board watch` and its managed child processes.

#[cfg(unix)]
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

/// Minimum soft `RLIMIT_NOFILE` limit ensured by `board watch` and `AcpRunner` on Unix,
/// and emitted in generated launchd/systemd service definitions.
///
/// macOS launchd agents inherit a default soft file-descriptor limit of 256 (`ulimit -Sn`),
/// which causes concurrent test suites (such as `cargo test --workspace`) run by managed
/// workers and review judges to fail with `EMFILE` (`TooManyOpenFiles`).
pub const NOFILE_SOFT_TARGET: u64 = 8192;

/// POSIX `OPEN_MAX` on macOS: a safe ceiling accepted by `setrlimit(RLIMIT_NOFILE)` even when
/// `rlim_max == RLIM_INFINITY` and `kern.maxfilesperproc` cannot be queried.
#[cfg(target_os = "macos")]
const MACOS_OPEN_MAX: u64 = 10_240;

/// Outcome of attempting to raise the current process's soft `RLIMIT_NOFILE` limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NofileRaiseOutcome {
    /// Soft limit was already `>= target` (or already unlimited), or the effective ceiling
    /// (`rlim_max` / platform cap) did not allow raising above `current`.
    Unchanged {
        current: Option<u64>,
        maximum: Option<u64>,
    },
    /// Soft limit was raised from `previous` to `current`.
    Raised {
        previous: u64,
        current: u64,
        maximum: Option<u64>,
    },
    /// Platform has no POSIX `RLIMIT_NOFILE` (non-Unix).
    Unsupported,
}

/// Computes the updated `(current, maximum)` `RLIMIT_NOFILE` pair needed to raise the soft
/// limit toward `target`, clamped to `maximum` (when finite) and `platform_ceiling` (when
/// present). Returns `None` when the current soft limit already meets `target`, is unlimited,
/// or cannot be raised above its current value.
#[cfg(any(unix, test))]
pub(crate) fn compute_raised_nofile(
    current: Option<u64>,
    maximum: Option<u64>,
    target: u64,
    platform_ceiling: Option<u64>,
) -> Option<(u64, Option<u64>)> {
    let cur = current?; // None == RLIM_INFINITY, already >= any finite target.
    if cur >= target {
        return None;
    }
    let mut desired = target;
    if let Some(max) = maximum {
        desired = desired.min(max);
    }
    if let Some(ceiling) = platform_ceiling {
        desired = desired.min(ceiling);
    }
    if desired <= cur {
        return None;
    }
    Some((desired, maximum))
}

#[cfg(any(target_os = "macos", test))]
fn parse_sysctl_u64(raw: &str) -> Option<u64> {
    raw.trim().parse::<u64>().ok().filter(|&v| v > 0)
}

#[cfg(target_os = "macos")]
fn macos_nofile_ceiling() -> u64 {
    // Clamp to both `kern.maxfilesperproc` (when readable) and `MACOS_OPEN_MAX` (10240) so
    // `setrlimit(RLIMIT_NOFILE)` never fails with `EINVAL` on macOS when `rlim_max` is
    // `RLIM_INFINITY` or when the kernel per-process file cap was lowered.
    let sysctl_cap = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "kern.maxfilesperproc"])
        .output()
        .ok()
        .filter(|out| out.status.success())
        .and_then(|out| parse_sysctl_u64(&String::from_utf8_lossy(&out.stdout)));
    match sysctl_cap {
        Some(cap) => cap.min(MACOS_OPEN_MAX),
        None => MACOS_OPEN_MAX,
    }
}

/// Raises the current process's soft `RLIMIT_NOFILE` limit to at least `target` on Unix,
/// clamped to `rlim_max` and (on macOS) `min(kern.maxfilesperproc, OPEN_MAX)` so `setrlimit`
/// never fails with `EINVAL` when `rlim_max == RLIM_INFINITY`. Leaves limits already `>= target`
/// (or unlimited) untouched.
#[cfg(unix)]
pub fn raise_nofile_soft_limit(target: u64) -> std::io::Result<NofileRaiseOutcome> {
    let lim = getrlimit(Resource::Nofile);
    let Some(cur) = lim.current else {
        return Ok(NofileRaiseOutcome::Unchanged {
            current: lim.current,
            maximum: lim.maximum,
        });
    };
    if cur >= target {
        return Ok(NofileRaiseOutcome::Unchanged {
            current: lim.current,
            maximum: lim.maximum,
        });
    }

    #[cfg(target_os = "macos")]
    let platform_ceiling = Some(macos_nofile_ceiling());
    #[cfg(not(target_os = "macos"))]
    let platform_ceiling = None;

    let Some((desired, maximum)) =
        compute_raised_nofile(lim.current, lim.maximum, target, platform_ceiling)
    else {
        return Ok(NofileRaiseOutcome::Unchanged {
            current: lim.current,
            maximum: lim.maximum,
        });
    };

    setrlimit(
        Resource::Nofile,
        Rlimit {
            current: Some(desired),
            maximum,
        },
    )
    .map_err(std::io::Error::from)?;

    let after = getrlimit(Resource::Nofile);
    Ok(NofileRaiseOutcome::Raised {
        previous: cur,
        current: after.current.unwrap_or(desired),
        maximum: after.maximum,
    })
}

#[cfg(not(unix))]
pub fn raise_nofile_soft_limit(_target: u64) -> std::io::Result<NofileRaiseOutcome> {
    Ok(NofileRaiseOutcome::Unsupported)
}

/// Ensures the soft `RLIMIT_NOFILE` limit is at least [`NOFILE_SOFT_TARGET`], logging the
/// change (or a warning if `setrlimit` fails) without aborting daemon startup or child spawn.
pub fn ensure_nofile_soft_limit_for_watch() {
    match raise_nofile_soft_limit(NOFILE_SOFT_TARGET) {
        Ok(NofileRaiseOutcome::Raised {
            previous,
            current,
            maximum,
        }) => {
            tracing::info!(
                target: "board::daemon",
                previous,
                current,
                maximum = ?maximum,
                target = NOFILE_SOFT_TARGET,
                "raised soft RLIMIT_NOFILE"
            );
        }
        Ok(NofileRaiseOutcome::Unchanged { .. } | NofileRaiseOutcome::Unsupported) => {}
        Err(err) => {
            tracing::warn!(
                target: "board::daemon",
                target = NOFILE_SOFT_TARGET,
                "could not raise soft RLIMIT_NOFILE: {err}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raises_macos_launchd_default_when_hard_limit_is_infinity() {
        assert_eq!(
            compute_raised_nofile(Some(256), None, NOFILE_SOFT_TARGET, Some(10_240)),
            Some((8192, None))
        );
    }

    #[test]
    fn clamps_to_hard_limit_when_lower_than_target() {
        assert_eq!(
            compute_raised_nofile(Some(256), Some(4096), NOFILE_SOFT_TARGET, Some(10_240)),
            Some((4096, Some(4096)))
        );
    }

    #[test]
    fn clamps_to_platform_ceiling_when_hard_limit_is_infinity() {
        // Large caller target clamps to macOS OPEN_MAX instead of passing RLIM_INFINITY.
        assert_eq!(
            compute_raised_nofile(Some(256), None, u64::MAX, Some(10_240)),
            Some((10_240, None))
        );
        // Tight kern.maxfilesperproc caps the target below 8192.
        assert_eq!(
            compute_raised_nofile(Some(256), None, NOFILE_SOFT_TARGET, Some(4096)),
            Some((4096, None))
        );
    }

    #[test]
    fn leaves_limits_already_at_or_above_target_or_unlimited_untouched() {
        assert_eq!(
            compute_raised_nofile(Some(8192), None, NOFILE_SOFT_TARGET, Some(10_240)),
            None
        );
        assert_eq!(
            compute_raised_nofile(Some(1_048_575), None, NOFILE_SOFT_TARGET, Some(10_240)),
            None
        );
        assert_eq!(
            compute_raised_nofile(None, None, NOFILE_SOFT_TARGET, Some(10_240)),
            None
        );
    }

    #[test]
    fn leaves_limit_untouched_when_hard_limit_or_ceiling_equals_or_is_below_current() {
        assert_eq!(
            compute_raised_nofile(Some(256), Some(256), NOFILE_SOFT_TARGET, Some(10_240)),
            None
        );
        assert_eq!(
            compute_raised_nofile(Some(512), None, NOFILE_SOFT_TARGET, Some(256)),
            None
        );
        assert_eq!(
            compute_raised_nofile(Some(256), None, NOFILE_SOFT_TARGET, Some(0)),
            None
        );
    }

    #[test]
    fn parses_sysctl_positive_u64() {
        assert_eq!(parse_sysctl_u64("184320\n"), Some(184_320));
        assert_eq!(parse_sysctl_u64("  10240 "), Some(10_240));
        assert_eq!(parse_sysctl_u64("0\n"), None);
        assert_eq!(parse_sysctl_u64(""), None);
        assert_eq!(parse_sysctl_u64("unlimited"), None);
    }
}
