import { MessageStore } from "../intake/postgres/store.js";
import { importLegacy } from "../intake/migration/import.js";
const store = await new MessageStore().init();
try {
  console.log(
    "Central intake import:",
    JSON.stringify(await importLegacy(store)),
  );
} finally {
  await store.close();
}
