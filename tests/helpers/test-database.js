export function testDatabaseUrl() {
  const value = process.env.TEST_DATABASE_URL;
  if (!value)
    throw new Error(
      "Set TEST_DATABASE_URL to an isolated test database, or run make test.",
    );
  return value;
}
