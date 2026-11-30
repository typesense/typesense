import { mkdtemp, rm } from "fs/promises";
import { tmpdir } from "os";
import path from "path";

import ora from "ora";
import { describe, expect, test } from "vitest";

import { TypesenseProcessManager } from "../src/services/typesense-process";

describe("TypesenseProcessManager.setupNodes", () => {
  test("returns an error when data directories are missing", async () => {
    const workingDir = await mkdtemp(path.join(tmpdir(), "typesense-process-test-"));

    try {
      const manager = new TypesenseProcessManager(
        ora({ isSilent: true }),
        "typesense-server",
        "xyz",
        workingDir,
        undefined,
        "127.0.0.1",
      );

      const result = await manager.setupNodes({ skipCleanup: true });

      expect(result.isErr()).toBe(true);
      if (result.isErr()) {
        expect(result.error.message).toBe("Directories do not exist");
      }
    } finally {
      await rm(workingDir, { recursive: true, force: true });
    }
  });
});
