import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { describe, expect, test } from "vite-plus/test";
import { LATIN, LATIN_EXT, registerFonts } from "./fonts.ts";

const require = createRequire(import.meta.url);

function extractUnicodeRanges(cssPath: string): Map<string, string> {
  const css = readFileSync(cssPath, "utf8");
  const ranges = new Map<string, string>();
  for (const block of css.split("@font-face").slice(1)) {
    const file = block.match(/files\/(inter-[^)]+\.woff2)/)?.[1];
    const range = block.match(/unicode-range:\s*([^;]+);/)?.[1]?.trim();
    if (file && range) ranges.set(file, range);
  }
  return ranges;
}

describe("Inter font registration", () => {
  test("unicodeRange constants match @fontsource-variable/inter opsz CSS", () => {
    const normal = extractUnicodeRanges(require.resolve("@fontsource-variable/inter/opsz.css"));
    const italic = extractUnicodeRanges(
      require.resolve("@fontsource-variable/inter/opsz-italic.css"),
    );

    expect(LATIN).toBe(normal.get("inter-latin-opsz-normal.woff2"));
    expect(LATIN).toBe(italic.get("inter-latin-opsz-italic.woff2"));
    expect(LATIN_EXT).toBe(normal.get("inter-latin-ext-opsz-normal.woff2"));
  });

  test("registers latin-ext before latin so latin wins on shared codepoints", () => {
    const added: {
      family: string;
      source: string;
      descriptors: FontFaceDescriptors | undefined;
    }[] = [];
    const OriginalFontFace = globalThis.FontFace;
    const originalFonts = Object.getOwnPropertyDescriptor(document, "fonts");

    class MockFontFace {
      family: string;
      source: string;
      descriptors: FontFaceDescriptors | undefined;
      constructor(family: string, source: string, descriptors?: FontFaceDescriptors) {
        this.family = family;
        this.source = source;
        this.descriptors = descriptors;
      }
    }

    globalThis.FontFace = MockFontFace as unknown as typeof FontFace;
    Object.defineProperty(document, "fonts", {
      configurable: true,
      value: {
        add(face: MockFontFace) {
          added.push(face);
        },
      },
    });

    try {
      registerFonts();
    } finally {
      globalThis.FontFace = OriginalFontFace;
      if (originalFonts) {
        Object.defineProperty(document, "fonts", originalFonts);
      } else {
        delete (document as { fonts?: unknown }).fonts;
      }
    }

    expect(added).toHaveLength(3);
    expect(added.map((f) => f.family)).toEqual(["Inter", "Inter", "Inter"]);
    expect(added.map((f) => f.descriptors?.style)).toEqual(["normal", "normal", "italic"]);
    expect(added.map((f) => f.descriptors?.unicodeRange)).toEqual([LATIN_EXT, LATIN, LATIN]);
    for (const face of added) {
      expect(face.source).toMatch(/^url\(".+"\) format\("woff2"\)$/);
      expect(face.source).not.toContain("data:");
    }
  });
});
