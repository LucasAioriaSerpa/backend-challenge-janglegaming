import { describe, expect, it } from "bun:test";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import path from "node:path";

const PROJECT_ROOT = path.resolve(import.meta.dir, "..", "..");
const DOMAIN_DIR = path.join(PROJECT_ROOT, "src", "domain");
const APPLICATION_DIR = path.join(PROJECT_ROOT, "src", "application");
const INFRASTRUCTURE_DIR = path.join(PROJECT_ROOT, "src", "infrastructure");
const INTERFACES_DIR = path.join(PROJECT_ROOT, "src", "interfaces");

const FORBIDDEN_PACKAGE_PATTERNS: readonly RegExp[] = [
  /^@nestjs(\/|$)/,
  /^@mikro-orm(\/|$)/,
  /^aws-sdk(\/|$)/,
  /^@aws-sdk(\/|$)/,
  /^pg(\/|$)/,
];

function collectTypeScriptFiles(dir: string): string[] {
  if (!existsSync(dir)) {
    return [];
  }

  const results: string[] = [];
  const entries = readdirSync(dir, { withFileTypes: true });

  for (const entry of entries) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...collectTypeScriptFiles(fullPath));
    } else if (
      entry.isFile() &&
      entry.name.endsWith(".ts") &&
      !entry.name.endsWith(".d.ts")
    ) {
      results.push(fullPath);
    }
  }

  return results;
}

function extractModuleSpecifiers(source: string): string[] {
  const specifiers: string[] = [];

  const staticImportExportRegex =
    /(?:^|\s)(?:import|export)\s+(?:type\s+)?(?:[^'"`;]*?\s+from\s+)?['"]([^'"]+)['"]/gm;
  for (const match of source.matchAll(staticImportExportRegex)) {
    const spec = match[1];
    if (spec) {
      specifiers.push(spec);
    }
  }

  const dynamicImportRequireRegex =
    /(?:import|require)\s*\(\s*['"]([^'"]+)['"]\s*\)/gm;
  for (const match of source.matchAll(dynamicImportRequireRegex)) {
    const spec = match[1];
    if (spec) {
      specifiers.push(spec);
    }
  }

  return specifiers;
}

function isInsideDirectory(targetPath: string, directoryPath: string): boolean {
  const relative = path.relative(directoryPath, targetPath);
  return (
    relative !== "" && !relative.startsWith("..") && !path.isAbsolute(relative)
  );
}

describe("Architecture Dependency Rules", () => {
  it("ensures src/domain does not import application, infrastructure, interfaces, NestJS, MikroORM, aws-sdk, or pg", () => {
    const domainFiles = collectTypeScriptFiles(DOMAIN_DIR);
    expect(domainFiles.length).toBeGreaterThan(0);

    const violations: string[] = [];

    for (const filePath of domainFiles) {
      const content = readFileSync(filePath, "utf8");
      const specifiers = extractModuleSpecifiers(content);
      const relFile = path.relative(PROJECT_ROOT, filePath);

      for (const spec of specifiers) {
        if (FORBIDDEN_PACKAGE_PATTERNS.some((pattern) => pattern.test(spec))) {
          violations.push(`${relFile} imports forbidden package "${spec}"`);
          continue;
        }

        if (spec.startsWith(".")) {
          const resolved = path.resolve(path.dirname(filePath), spec);
          if (
            isInsideDirectory(resolved, APPLICATION_DIR) ||
            isInsideDirectory(resolved, INFRASTRUCTURE_DIR) ||
            isInsideDirectory(resolved, INTERFACES_DIR)
          ) {
            violations.push(`${relFile} imports outer layer "${spec}"`);
          }
        } else if (
          /(^|\/)(application|infrastructure|interfaces)(\/|$)/.test(spec)
        ) {
          violations.push(`${relFile} imports outer layer "${spec}"`);
        }
      }
    }

    expect(violations).toEqual([]);
  });

  it("ensures src/application only imports domain/application and never infrastructure, interfaces, NestJS, MikroORM, aws-sdk, or pg", () => {
    const appFiles = collectTypeScriptFiles(APPLICATION_DIR);
    const violations: string[] = [];

    for (const filePath of appFiles) {
      const content = readFileSync(filePath, "utf8");
      const specifiers = extractModuleSpecifiers(content);
      const relFile = path.relative(PROJECT_ROOT, filePath);

      for (const spec of specifiers) {
        if (FORBIDDEN_PACKAGE_PATTERNS.some((pattern) => pattern.test(spec))) {
          violations.push(`${relFile} imports forbidden package "${spec}"`);
          continue;
        }

        if (spec.startsWith(".")) {
          const resolved = path.resolve(path.dirname(filePath), spec);
          if (
            isInsideDirectory(resolved, INFRASTRUCTURE_DIR) ||
            isInsideDirectory(resolved, INTERFACES_DIR)
          ) {
            violations.push(`${relFile} imports outer layer "${spec}"`);
          }
        } else if (/(^|\/)(infrastructure|interfaces)(\/|$)/.test(spec)) {
          violations.push(`${relFile} imports outer layer "${spec}"`);
        }
      }
    }

    expect(violations).toEqual([]);
  });
});
