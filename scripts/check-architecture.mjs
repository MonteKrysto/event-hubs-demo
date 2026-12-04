import { resolve, relative, dirname } from "node:path";
import { API } from "typescript/unstable/sync";
import {
  isImportDeclaration,
  isExportDeclaration,
  isFunctionDeclaration,
  isMethodDeclaration,
  isArrowFunction,
  isFunctionExpression,
  isClassDeclaration,
  isConstructorDeclaration,
  isGetAccessorDeclaration,
  isSetAccessorDeclaration,
  SyntaxKind,
} from "typescript/unstable/ast";

// The compiler AST checks executable structure, including nested callbacks, rather than counting braces in SQL strings.
// This API is tied to the pinned TypeScript version; update this check when upgrading the compiler.
const root = resolve("src"),
  api = new API({ cwd: process.cwd() }),
  violations = [];
const limits = { module: 250, function: 80, class: 150 };
let modules = 0;
const imports = new Map();
try {
  const snapshot = api.updateSnapshot({
    openProjects: ["tsconfig.server.json"],
  });
  const project = snapshot.getProjects()[0];
  for (const path of project.rootFiles) {
    if (!path.startsWith(root + "/") || path.endsWith(".d.ts")) continue;
    const file = project.program.getSourceFile(path),
      name = relative(root, path),
      text = file.text;
    modules++;
    const dependencies = [];
    imports.set(path, dependencies);
    const fail = (node, message) =>
      violations.push(
        `${name}:${file.getLineAndCharacterOfPosition(node.getStart(file)).line + 1}: ${message}`,
      );
    if (text.trimEnd().split("\n").length > limits.module)
      fail(
        file,
        `module exceeds ${limits.module} lines; split by responsibility`,
      );
    if (/@ts-(ignore|nocheck|expect-error)/.test(text))
      fail(file, "TypeScript suppression is not permitted in backend source");
    function visit(node) {
      if (node.kind === SyntaxKind.AnyKeyword)
        fail(node, "use a concrete type or validate unknown at the boundary");
      if (
        (isFunctionDeclaration(node) ||
          isConstructorDeclaration(node) ||
          isGetAccessorDeclaration(node) ||
          isSetAccessorDeclaration(node) ||
          isMethodDeclaration(node) ||
          isArrowFunction(node) ||
          isFunctionExpression(node)) &&
        node.body
      ) {
        const length = node.body.getText(file).split("\n").length;
        if (length > limits.function)
          fail(
            node,
            `function body has ${length} lines; maximum is ${limits.function}`,
          );
      }
      if (
        isClassDeclaration(node) &&
        node.getText(file).split("\n").length > limits.class
      )
        fail(
          node,
          `class exceeds ${limits.class} lines; separate collaborators`,
        );
      if (
        (isImportDeclaration(node) || isExportDeclaration(node)) &&
        node.moduleSpecifier
      ) {
        const dependency = node.moduleSpecifier.text,
          typeOnly = node.isTypeOnly || node.importClause?.isTypeOnly;
        if (dependency.startsWith(".")) {
          const resolved = resolve(dirname(path), dependency).replace(
            /\.js$/,
            ".ts",
          );
          dependencies.push(resolved);
          const target = relative(root, resolved);
          if (!name.startsWith("apps/") && target.startsWith("apps/"))
            fail(node, "feature modules cannot import process entrypoints");
          if (
            name.startsWith("infrastructure/") &&
            !target.startsWith("infrastructure/") &&
            !target.startsWith("shared/") &&
            !(typeOnly && target === "messaging/contracts.ts")
          )
            fail(
              node,
              "infrastructure must not depend on feature implementations",
            );
          if (
            (name.startsWith("delivery/") ||
              name === "producer/outbox-publisher.ts") &&
            (target.startsWith("infrastructure/") ||
              target.includes("/postgres/"))
          )
            fail(node, "worker logic must use ports; wire adapters in apps/");
          if (
            (name.includes("/domain/") || name.startsWith("messaging/")) &&
            (target.startsWith("infrastructure/") ||
              target.includes("/postgres/") ||
              target.includes("/http/") ||
              target.startsWith("apps/"))
          )
            fail(node, "domain rules cannot depend on persistence or HTTP");
        }
        if (
          !typeOnly &&
          ["pg", "express", "kafkajs"].includes(dependency) &&
          (name.startsWith("delivery/") ||
            name.includes("/domain/") ||
            name.startsWith("messaging/"))
        )
          fail(node, "domain and delivery logic cannot import runtime drivers");
      }
      node.forEachChild(visit);
    }
    visit(file);
  }
  const reached = new Set();
  function visitImports(path) {
    if (reached.has(path)) return;
    reached.add(path);
    for (const dependency of imports.get(path) || []) visitImports(dependency);
  }
  for (const entry of ["apps/producer.ts", "apps/consumer.ts", "apps/ready.ts"])
    visitImports(resolve(root, entry));
  for (const path of imports.keys())
    if (!reached.has(path))
      violations.push(
        `${relative(root, path)}: module is unreachable from application entrypoints`,
      );
  snapshot.dispose();
} finally {
  api.close();
}
if (violations.length) {
  console.error(violations.join("\n"));
  process.exitCode = 1;
} else
  console.log(
    `Architecture checks passed for ${modules} backend modules (250-line modules, 150-line classes, 80-line function bodies, typed boundaries).`,
  );
