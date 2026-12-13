import { cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync } from "node:fs";
import { isBuiltin } from "node:module";
import { tmpdir } from "node:os";
import { dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { build } from "esbuild";
import ts from "typescript";
import { afterAll, describe, expect, it } from "vitest";

const pluginRoot = realpathSync(resolve(import.meta.dirname, ".."));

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
const PLUGIN_SDK_SPECIFIERS = [
  "@getpaseo/plugin",
  ...PLUGIN_SERVER_ONLY_SDK_SPECIFIERS,
  ...PLUGIN_CLIENT_ONLY_SDK_SPECIFIERS,
];
const SERVER_HOST_MODULES = [...PLUGIN_SDK_SPECIFIERS, "zod"];

type Target = "client" | "server" | "shared";
type ImportKind = "import-statement" | "dynamic-import" | "require-call" | "type-reference";
interface PluginImport {
  specifier: string;
  kind: ImportKind;
  typeOnly: boolean;
}

function readImports(fileName: string, text: string): PluginImport[] {
  const source = ts.createSourceFile(fileName, text, ts.ScriptTarget.Latest, true);
  const imports: PluginImport[] = [];
  const add = (node: ts.Node | undefined, typeOnly: boolean, kind: ImportKind = "import-statement") => {
    if (node && ts.isStringLiteralLike(node)) {
      imports.push({ specifier: node.text, kind, typeOnly: source.isDeclarationFile || typeOnly });
    }
  };
  const onlyTypeBindings = (bindings: ts.NamedImportBindings | ts.NamedExportBindings | undefined) =>
    !!bindings &&
    (ts.isNamedImports(bindings) || ts.isNamedExports(bindings)) &&
    bindings.elements.length > 0 &&
    bindings.elements.every((element) => element.isTypeOnly);
  const visit = (node: ts.Node) => {
    if (ts.isImportDeclaration(node)) {
      const clause = node.importClause;
      add(
        node.moduleSpecifier,
        !!clause?.isTypeOnly || (!clause?.name && onlyTypeBindings(clause?.namedBindings)),
      );
    } else if (ts.isExportDeclaration(node)) {
      add(node.moduleSpecifier, node.isTypeOnly || onlyTypeBindings(node.exportClause));
    } else if (ts.isImportTypeNode(node) && ts.isLiteralTypeNode(node.argument)) {
      add(node.argument.literal, true);
    } else if (ts.isImportEqualsDeclaration(node) && ts.isExternalModuleReference(node.moduleReference)) {
      add(node.moduleReference.expression, node.isTypeOnly, "require-call");
    } else if (ts.isCallExpression(node)) {
      if (node.expression.kind === ts.SyntaxKind.ImportKeyword) {
        add(node.arguments[0], false, "dynamic-import");
      } else if (ts.isIdentifier(node.expression) && node.expression.text === "require") {
        add(node.arguments[0], false, "require-call");
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(source);
  for (const reference of source.referencedFiles) {
    imports.push({ specifier: resolve(dirname(fileName), reference.fileName), kind: "import-statement", typeOnly: true });
  }
  for (const reference of source.typeReferenceDirectives) {
    imports.push({ specifier: reference.fileName, kind: "type-reference", typeOnly: true });
  }
  return imports;
}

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

const isNodeSpecifier = (specifier: string) =>
  isBuiltin(specifier) || specifier.startsWith("node:") || specifier === "@types/node";

function declaredPackage({ specifier, kind, typeOnly }: PluginImport): string {
  if (kind === "type-reference") return `@types/${specifier.replace(/^@/, "").replace("/", "__")}`;
  if (typeOnly && specifier === "node") return "@types/node";
  return specifier;
}

function runtimeSpecifierError(specifier: string, target: Target): string | null {
  if (specifier === "@getpaseo/plugin/client/host") return "host-private";
  if (
    (specifier === "@getpaseo/plugin" ||
      specifier.startsWith("@getpaseo/plugin/") ||
      specifier === "@paseo/plugin" ||
      specifier.startsWith("@paseo/plugin/")) &&
    !PLUGIN_SDK_SPECIFIERS.includes(specifier)
  ) {
    return "Unknown SDK";
  }
  if (target !== "server" && isNodeSpecifier(specifier)) return "Node";
  if (target !== "server" && PLUGIN_SERVER_ONLY_SDK_SPECIFIERS.includes(specifier)) return "server-only";
  if (
    target !== "client" &&
    (PLUGIN_CLIENT_ONLY_SDK_SPECIFIERS.includes(specifier) ||
      /^((?:@types\/)?react(?:-dom|-native)?|use-sync-external-store|@tanstack\/react-query)(\/|$)/.test(specifier))
  ) {
    return "client-only";
  }
  return null;
}

const RELATIVE_EXTENSIONS = ["", ".ts", ".tsx", ".mts", ".cts", ".js", ".mjs", ".cjs", ".jsx", ".json", ".d.ts", ".d.mts", "/index.ts", "/index.tsx"];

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
  if (
    PLUGIN_SDK_SPECIFIERS.includes(specifier) ||
    /^(zod|react|react-native|@tanstack\/react-query)(\/|$)/.test(specifier) ||
    isNodeSpecifier(specifier) ||
    declaredPackage(imported) === "@types/node"
  ) {
    return null;
  }
  return `${specifier} (${typeOnly ? "type-only" : imported.kind}) needs a local node_modules install`;
}

const isTestFile = (name: string) => /\.test\.|\.test-support\./.test(name);

function pluginSources(root: string): string[] {
  const files = readdirSync(root)
    .filter((name) => /^index\.(client|server)\.tsx?$/.test(name))
    .map((name) => join(root, name));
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

describe("completion-beacon compiler compatibility (Paseo 0.19.1 rules)", () => {
  const copies: string[] = [];
  afterAll(() => {
    for (const copy of copies) rmSync(copy, { recursive: true, force: true });
  });

  it("accepts every import in every non-test plugin source", () => {
    const sources = pluginSources(pluginRoot);
    expect(sources.map((file) => relative(pluginRoot, file))).toEqual([
      "index.server.ts",
      "server/beacon-controller.server.ts",
      "server/beacon-decision.server.ts",
      "server/beacon-guards.server.ts",
      "server/subscription-store.server.ts",
      "shared/beacon.shared.ts",
    ]);
    const errors = sources.flatMap((file) =>
      readImports(file, readFileSync(file, "utf8")).flatMap((imported) => {
        const error = importError(file, imported, pluginRoot);
        return error ? [`${relative(pluginRoot, file)}: ${error}`] : [];
      }),
    );
    expect(errors).toEqual([]);
  });

  it("bundles index.server.ts without node_modules", async () => {
    const copy = realpathSync(mkdtempSync(join(tmpdir(), "completion-beacon-compile-")));
    copies.push(copy);
    for (let directory = copy; ; directory = dirname(directory)) {
      if (existsSync(join(directory, "node_modules"))) {
        throw new Error(`node_modules is reachable from ${directory}`);
      }
      if (dirname(directory) === directory) break;
    }
    const plugin = join(copy, "completion-beacon");
    mkdirSync(plugin);
    for (const name of ["paseo-plugin.json", "tsconfig.json", "index.server.ts", "server", "shared"]) {
      cpSync(join(pluginRoot, name), join(plugin, name), {
        recursive: true,
        filter: (source) => !isTestFile(source) && !source.split(sep).includes("node_modules"),
      });
    }

    const result = await build({
      absWorkingDir: plugin,
      entryPoints: [join(plugin, "index.server.ts")],
      bundle: true,
      format: "cjs",
      platform: "node",
      target: "node20",
      external: SERVER_HOST_MODULES,
      logLevel: "silent",
      treeShaking: true,
      write: false,
    });
    expect(result.errors).toEqual([]);
  });
});
