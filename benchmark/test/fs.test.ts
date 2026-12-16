import { mkdtemp, rm } from "fs/promises";
import { tmpdir } from "os";
import path from "path";

import { afterEach, describe, expect, it } from "vitest";

import { safeMakeOrEmptyDir } from "../src/utils/fs";

describe("safeMakeOrEmptyDir", () => {
  let root: string | undefined;

  afterEach(async () => {
    if (root) await rm(root, { recursive: true, force: true });
  });

  it("returns the requested directory when parents are created", async () => {
    root = await mkdtemp(path.join(tmpdir(), "ts-bench-"));
    const directory = path.join(root, "parent", "child");

    const result = await safeMakeOrEmptyDir({ directory, options: { recursive: true } });

    expect(result._unsafeUnwrap()).toBe(directory);
  });

  it("creates a directory without the recursive option", async () => {
    root = await mkdtemp(path.join(tmpdir(), "ts-bench-"));
    const directory = path.join(root, "child");

    const result = await safeMakeOrEmptyDir({ directory, options: {} });

    expect(result._unsafeUnwrap()).toBe(directory);
  });
});
