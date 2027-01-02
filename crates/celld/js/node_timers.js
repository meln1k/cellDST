// node:timers/promises for Cells.
//
// Injected lazily into the generated stub module, so an isolate that never
// imports it pays nothing.
(() => {
  const setTimeout_ = (ms, value, options) =>
    new Promise((resolve, reject) => {
      const signal = options && options.signal;
      if (signal && signal.aborted) {
        reject(signal.reason);
        return;
      }
      let onAbort;
      const id = __celld.__setTimer(() => {
        if (signal && onAbort) signal.removeEventListener("abort", onAbort);
        resolve(value);
      }, Number(ms) || 0);
      if (signal) {
        onAbort = () => {
          __celld.__clearTimer(id);
          reject(signal.reason);
        };
        signal.addEventListener("abort", onAbort, { once: true });
      }
    });

  const setImmediate_ = (value, options) => setTimeout_(0, value, options);

  // Yields once per interval until the caller stops iterating or aborts.
  async function* setInterval_(ms, value, options) {
    for (;;) {
      await setTimeout_(ms, undefined, options);
      yield value;
    }
  }

  __celld.__timersPromises = {
    setTimeout: setTimeout_,
    setImmediate: setImmediate_,
    setInterval: setInterval_,
    scheduler: {
      wait: (ms, options) => setTimeout_(ms, undefined, options),
      yield: () => setImmediate_(undefined),
    },
  };
})();
