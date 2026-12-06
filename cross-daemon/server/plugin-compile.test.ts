import { cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { isBuiltin } from "node:module";
import { tmpdir } from "node:os";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { build } from "esbuild";
// Paseo 0.19.1 reads plugin imports with the TypeScript 5.9 compiler API; TypeScript 7 has no JS API.
import ts from "typescript5";
import { afterAll, describe, expect, it } from "vitest";

// Paseo 0.19.1 compiles a plugin from its installed folder. A git install (`paseo plugin add <git URL>`)
// has no node_modules there, so every import must be one the compiler accepts without a local install.
// These tests mirror the 0.19.1 compiler (@getpaseo/server plugins/compiler-build.js,
// compiler-imports.js, plugin-sdk-specifiers.js), which @getpaseo/server does not export.

// Set CROSS_DAEMON_COMPILE_ROOT to check another checkout of this plugin folder.
const pluginRoot = realpathSync(process.env.CROSS_DAEMON_COMPILE_ROOT ?? resolve(import.meta.dirname, ".."));

// Copied verbatim from Paseo 0.19.1 plugin-sdk-specifiers.js.
const PLUGIN_CLIENT_ONLY_SDK_SPECIFIERS = [
  "@getpaseo/plugin/client",
  "@getpaseo/plugin/client/ui",
  "@getpaseo/plugin/client/react-native",
];
const PLUGIN_SERVER_ONLY_SDK_SPECIFIERS = [
  "@getpaseo/plugin/server",
  "@getpaseo/plugin/server/provider",
  "@getpaseo/plugin/server/usage",
  "@getpaseo/plugin/server/acp",
];
const PLUGIN_SDK_SPECIFIERS = ["@getpaseo/plugin", ...PLUGIN_SERVER_ONLY_SDK_SPECIFIERS, ...PLUGIN_CLIENT_ONLY_SDK_SPECIFIERS];
const SERVER_HOST_MODULES = [...PLUGIN_SDK_SPECIFIERS, "zod"];
const CLIENT_HOST_MODULES = [...PLUGIN_SDK_SPECIFIERS, "@tanstack/react-query", "react", "react/jsx-runtime", "react-native", "zod"];

type Target = "client" | "server" | "shared";
type ImportKind = "import-statement" | "dynamic-import" | "require-call" | "type-reference";
interface PluginImport { specifier: string; kind: ImportKind; typeOnly: boolean }

// Same AST walk as compiler-imports.js `read`.
function readImports(fileName: string, text: string): PluginImport[] {
  const source = ts.createSourceFile(fileName, text, ts.ScriptTarget.Latest, true);
  const imports: PluginImport[] = [];
  const add = (node: ts.Node | undefined, typeOnly: boolean, kind: ImportKind = "import-statement") => {
    if (node && ts.isStringLiteralLike(node)) imports.push({ specifier: node.text, kind, typeOnly: source.isDeclarationFile || typeOnly });
  };
  const onlyTypeBindings = (bindings: ts.NamedImportBindings | ts.NamedExportBindings | undefined) =>
    !!bindings && (ts.isNamedImports(bindings) || ts.isNamedExports(bindings)) && bindings.elements.length > 0 && bindings.elements.every((element) => element.isTypeOnly);
  const visit = (node: ts.Node) => {
    if (ts.isImportDeclaration(node)) {
      const clause = node.importClause;
      add(node.moduleSpecifier, !!clause?.isTypeOnly || (!clause?.name && onlyTypeBindings(clause?.namedBindings)));
    } else if (ts.isExportDeclaration(node)) {
      add(node.moduleSpecifier, node.isTypeOnly || onlyTypeBindings(node.exportClause));
    } else if (ts.isImportTypeNode(node) && ts.isLiteralTypeNode(node.argument)) {
      add(node.argument.literal, true);
    } else if (ts.isImportEqualsDeclaration(node) && ts.isExternalModuleReference(node.moduleReference)) {
      add(node.moduleReference.expression, node.isTypeOnly, "require-call");
    } else if (ts.isCallExpression(node)) {
      if (node.expression.kind === ts.SyntaxKind.ImportKeyword) add(node.arguments[0], false, "dynamic-import");
      else if (ts.isIdentifier(node.expression) && node.expression.text === "require") add(node.arguments[0], false, "require-call");
    }
    ts.forEachChild(node, visit);
  };
  visit(source);
  for (const reference of source.referencedFiles) imports.push({ specifier: resolve(dirname(fileName), reference.fileName), kind: "import-statement", typeOnly: true });
  for (const reference of source.typeReferenceDirectives) imports.push({ specifier: reference.fileName, kind: "type-reference", typeOnly: true });
  return imports;
}

// compiler-build.js `directoryTarget`.
function directoryTarget(file: string, root: string): Target | "invalid" | null {
  const path = relative(root, file);
  if (path.startsWith("..") || isAbsolute(path)) return "invalid";
  const segments = path.split(sep);
  if (segments.includes("node_modules")) return null;
  if (segments[0] === "client" || segments[0] === "server" || segments[0] === "shared") return segments[0];
  if (/^index\.client\.tsx?$/.test(path)) return "client";
  if (/^index\.server\.tsx?$/.test(path)) return "server";
  return "invalid";
}

const isNodeSpecifier = (specifier: string) => isBuiltin(specifier) || specifier.startsWith("node:") || specifier === "@types/node";

function declaredPackage({ specifier, kind, typeOnly }: PluginImport): string {
  if (kind === "type-reference") return `@types/${specifier.replace(/^@/, "").replace("/", "__")}`;
  if (typeOnly && specifier === "node") return "@types/node";
  return specifier;
}

// compiler-build.js `runtimeSpecifierError`.
function runtimeSpecifierError(specifier: string, target: Target): string | null {
  if (specifier === "@getpaseo/plugin/client/host") return "host-private";
  if ((specifier === "@getpaseo/plugin" || specifier.startsWith("@getpaseo/plugin/") || specifier === "@paseo/plugin" || specifier.startsWith("@paseo/plugin/")) && !PLUGIN_SDK_SPECIFIERS.includes(specifier)) return "Unknown SDK";
  if (target !== "server" && isNodeSpecifier(specifier)) return "Node";
  if (target !== "server" && PLUGIN_SERVER_ONLY_SDK_SPECIFIERS.includes(specifier)) return "server-only";
  if (target !== "client" && (PLUGIN_CLIENT_ONLY_SDK_SPECIFIERS.includes(specifier) || /^((?:@types\/)?react(?:-dom|-native)?|use-sync-external-store|@tanstack\/react-query)(\/|$)/.test(specifier))) return "client-only";
  return null;
}

const RELATIVE_EXTENSIONS = ["", ".ts", ".tsx", ".mts", ".cts", ".js", ".mjs", ".cjs", ".jsx", ".json", ".d.ts", ".d.mts", "/index.ts", "/index.tsx"];

// The imports Paseo 0.19.1 accepts from a plugin folder without node_modules: the host-provided SDK,
// zod and (client) React modules, Node builtins (server), type-only @getpaseo/protocol/* and relative
// files inside the plugin that respect the client/server/shared boundary.
function importError(file: string, imported: PluginImport, root: string): string | null {
  const location = directoryTarget(file, root);
  if (location === "invalid" || location === null) return `${relative(root, file)} is not a plugin module`;
  const owner: Target = location;
  const { specifier, typeOnly } = imported;
  const kind = runtimeSpecifierError(specifier, owner) ?? runtimeSpecifierError(declaredPackage(imported), owner);
  if (kind) return `${kind} module ${specifier} cannot be imported into the ${owner} bundle`;
  if (specifier.startsWith(".") || isAbsolute(specifier)) {
    const lexical = resolve(dirname(file), specifier);
    const target = directoryTarget(lexical, root);
    if (target === "invalid" || target === null) return `${specifier} leaves client/, server/ and shared/`;
    if (target !== "shared" && target !== owner) return `${target}-only module ${specifier} cannot be imported into the ${owner} bundle`;
    if (!RELATIVE_EXTENSIONS.some((extension) => existsSync(lexical + extension))) return `${specifier} does not exist`;
    return null;
  }
  if (typeOnly && specifier.startsWith("@getpaseo/protocol/")) return null;
  if (PLUGIN_SDK_SPECIFIERS.includes(specifier) || /^(zod|react|react-native|@tanstack\/react-query)(\/|$)/.test(specifier) || isNodeSpecifier(specifier) || declaredPackage(imported) === "@types/node") return null;
  return `${specifier} (${typeOnly ? "type-only" : imported.kind}) needs a local node_modules install`;
}

function checkSource(file: string, text: string, root: string): string[] {
  return readImports(file, text).flatMap((imported) => {
    const error = importError(file, imported, root);
    return error ? [`${relative(root, file)}: ${error}`] : [];
  });
}

const isTestFile = (name: string) => /\.test\.|\.test-support\./.test(name);

function pluginSources(root: string): string[] {
  const files = readdirSync(root).filter((name) => /^index\.(client|server)\.tsx?$/.test(name)).map((name) => join(root, name));
  for (const folder of ["client", "server", "shared"]) {
    const walk = (directory: string) => {
      if (!existsSync(directory)) return;
      for (const entry of readdirSync(directory, { withFileTypes: true })) {
        const path = join(directory, entry.name);
        if (entry.isDirectory()) walk(path);
        else if (/\.[cm]?[jt]sx?$/.test(entry.name) && !isTestFile(entry.name)) files.push(path);
      }
    };
    walk(join(root, folder));
  }
  return files.sort();
}

describe("compiler-accepted imports (Paseo 0.19.1 rules)", () => {
  it("accepts every import in every non-test plugin source", () => {
    const sources = pluginSources(pluginRoot);
    expect(sources.map((file) => relative(pluginRoot, file))).toEqual(expect.arrayContaining(["index.client.tsx", "index.server.ts", "server/relay-carrier.server.ts", "server/cross-daemon.server.ts", "shared/target-protocol.shared.mjs"]));
    expect(sources.some((file) => isTestFile(file))).toBe(false);
    const errors = sources.flatMap((file) => checkSource(file, readFileSync(file, "utf8"), pluginRoot));
    expect(errors).toEqual([]);
  });

  const server = join(pluginRoot, "server", "fixture.server.ts");
  const shared = join(pluginRoot, "shared", "fixture.shared.ts");
  const client = join(pluginRoot, "client", "fixture.client.ts");

  it.each([
    ["a type import from @getpaseo/client internals", server, 'import type { DaemonClientConfig } from "@getpaseo/client/internal/daemon-client";'],
    ["a typeof import() of @getpaseo/client internals", server, 'type DaemonClientModule = typeof import("@getpaseo/client/internal/daemon-client");'],
    ["a literal dynamic import of @getpaseo/client internals", server, 'const load = () => import("@getpaseo/client/internal/daemon-client");'],
    ["a value import of @getpaseo/protocol", server, 'import { parseConnectionOfferFromUrl } from "@getpaseo/protocol/connection-offer";'],
    ["a literal require of an external package", server, 'const ws = require("ws");'],
    ["a Node builtin in shared/", shared, 'import { join } from "node:path";'],
    ["a Node builtin in client/", client, 'import { readFileSync } from "fs";'],
    ["React in server/", server, 'import { useState } from "react";'],
    ["a client-only SDK in server/", server, 'import { useRpc } from "@getpaseo/plugin/client";'],
    ["a server-only SDK in shared/", shared, 'import type { PluginServerContext } from "@getpaseo/plugin/server";'],
    ["an unknown SDK entry", server, 'import { x } from "@getpaseo/plugin/internal";'],
    ["a relative import into scripts/", server, 'import "../scripts/target-cli.mjs";'],
    ["a relative import of a server module from client/", client, 'import { createRelayCarrier } from "../server/relay-carrier.server";'],
    ["a relative import outside the plugin", server, 'import "../../beam/index.server";'],
  ])("rejects %s", (_label, file, text) => {
    expect(checkSource(file, text, pluginRoot)).not.toEqual([]);
  });

  it.each([
    ["the plugin SDK", server, 'import type { PluginServerContext } from "@getpaseo/plugin/server";'],
    ["zod in shared/", shared, 'import { z } from "zod";'],
    ["React in client/", client, 'import { useState } from "react";'],
    ["a Node builtin in server/", server, 'import { join } from "node:path"; const net: typeof import("node:net") = require("node:net");'],
    ["a type-only @getpaseo/protocol import", server, 'import type { DaemonPermission } from "@getpaseo/protocol/messages";'],
    ["a non-literal host import", server, 'const load = (specifier: string) => import(specifier);'],
    ["a shared module from server/", server, 'import { relayCarrierReplySchema } from "../shared/relay-carrier.shared";'],
  ])("accepts %s", (_label, file, text) => {
    expect(checkSource(file, text, pluginRoot)).toEqual([]);
  });

  // The import lines that kept cross-daemon 0.11.0-relay.2 from compiling after a git install.
  it("rejects the host imports cross-daemon 0.11.0-relay.2 used", () => {
    const relayCarrier = [
      'import type { DaemonClientConfig } from "@getpaseo/client/internal/daemon-client";',
      'import type { WebSocketFactory } from "@getpaseo/client/internal/daemon-client-transport-types";',
      'import { parseConnectionOfferFromUrl } from "@getpaseo/protocol/connection-offer";',
      'import { buildRelayWebSocketUrl } from "@getpaseo/protocol/daemon-endpoints";',
      'type DaemonClientModule = typeof import("@getpaseo/client/internal/daemon-client");',
      'const loadDaemonClient: DaemonClientLoader = () => import("@getpaseo/client/internal/daemon-client");',
    ].join("\n");
    expect(checkSource(join(pluginRoot, "server", "relay-carrier.server.ts"), relayCarrier, pluginRoot)).toHaveLength(6);
    const crossDaemon = 'import { parseConnectionOfferFromUrl } from "@getpaseo/protocol/connection-offer";';
    expect(checkSource(join(pluginRoot, "server", "cross-daemon.server.ts"), crossDaemon, pluginRoot)).toHaveLength(1);
  });
});

// The real compiler is not exported, so this runs esbuild with its compileTarget options on a copy of
// the plugin that has no node_modules anywhere above it, as after `paseo plugin add <git URL>`.
describe("esbuild compile without node_modules (Paseo 0.19.1 compileTarget options)", () => {
  const copies: string[] = [];
  afterAll(() => {
    for (const copy of copies) rmSync(copy, { recursive: true, force: true });
  });

  function cleanCopy(): string {
    const copy = realpathSync(mkdtempSync(join(tmpdir(), "cross-daemon-compile-")));
    copies.push(copy);
    for (let directory = copy; ; directory = dirname(directory)) {
      if (existsSync(join(directory, "node_modules"))) throw new Error(`node_modules is reachable from ${directory}`);
      if (dirname(directory) === directory) break;
    }
    const plugin = join(copy, "cross-daemon");
    mkdirSync(plugin);
    for (const name of ["paseo-plugin.json", "tsconfig.json", "index.client.tsx", "index.server.ts", "client", "server", "shared"]) {
      cpSync(join(pluginRoot, name), join(plugin, name), { recursive: true, filter: (source) => !isTestFile(source) && !source.split(sep).includes("node_modules") });
    }
    return plugin;
  }

  async function compileTarget(entryPath: string, target: "client" | "server"): Promise<string[]> {
    const pluginDirectory = dirname(entryPath);
    try {
      await build({
        absWorkingDir: pluginDirectory,
        entryPoints: [entryPath],
        bundle: true,
        format: "cjs",
        jsx: "automatic",
        loader: { ".svg": "text" },
        platform: target === "server" ? "node" : "neutral",
        target: target === "server" ? "node20" : "es2020",
        mainFields: target === "client" ? ["module", "main"] : undefined,
        supported: target === "client" ? { "async-await": false } : undefined,
        external: target === "client" ? CLIENT_HOST_MODULES : SERVER_HOST_MODULES,
        metafile: true,
        logLevel: "silent",
        treeShaking: true,
        write: false,
      });
      return [];
    } catch (error) {
      const errors = (error as { errors?: Array<{ text: string }> }).errors;
      if (!errors) throw error;
      return errors.map((entry) => entry.text);
    }
  }

  it("compiles both entry points", async () => {
    const plugin = cleanCopy();
    expect(existsSync(join(plugin, "server", "relay-carrier.server.test.ts"))).toBe(false);
    expect(await compileTarget(join(plugin, "index.server.ts"), "server")).toEqual([]);
    expect(await compileTarget(join(plugin, "index.client.tsx"), "client")).toEqual([]);
  }, 60_000);

  it("fails to compile a literal import of the host client SDK", async () => {
    const plugin = cleanCopy();
    const entry = join(plugin, "index.server.ts");
    writeFileSync(entry, `${readFileSync(entry, "utf8")}\nexport const loadHostClient = () => import("@getpaseo/client/internal/daemon-client");\n`);
    const errors = await compileTarget(entry, "server");
    expect(errors).toEqual([expect.stringContaining('Could not resolve "@getpaseo/client/internal/daemon-client"')]);
  }, 60_000);
});
