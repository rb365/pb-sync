// node --import ./test/react18/use.mjs ...: every import of React gets the
// version installed next to this file.
import { registerHooks } from "node:module";

registerHooks({
  resolve(specifier, context, next) {
    if (/^(react|react-dom|scheduler)(\/|$)/.test(specifier)) return next(specifier, { ...context, parentURL: import.meta.url });
    return next(specifier, context);
  },
});
