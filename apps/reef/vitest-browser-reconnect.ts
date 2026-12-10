import type { Plugin } from 'vite'

// `@vitest/browser` 5.1.2 gives each socket attempt its own wait, and
// `waitForConnection()` returns whichever attempt is current. A page that starts
// waiting while an attempt fails keeps the failed attempt's wait, which can only
// time out, even though the reconnect two seconds later opens. On CI this fails
// a story file with "Cannot connect to the server in 60 seconds"
// (https://github.com/vitest-dev/vitest/issues/10166, open upstream).
const perAttemptWait = `	let openPromise;
	function reconnect(reset = false) {
		if (reset) {
			tries = reconnectTries;
		}
		ctx.ws = new WebSocket(ENTRY_URL);
		registerWS();
	}
	function registerWS() {
		openPromise = new Promise((resolve, reject) => {
			const timeout = setTimeout(() => {
				reject(new Error(\`Cannot connect to the server in \${connectTimeout / 1e3} seconds\`));
			}, connectTimeout);
			if (ctx.ws.OPEN === ctx.ws.readyState) {
				resolve();
			}
			// still have a listener even if it's already open to update tries
			ctx.ws.addEventListener("open", () => {
				tries = reconnectTries;
				resolve();
				clearTimeout(timeout);
			});
		});
		ctx.ws.addEventListener("message", (v) => {
			onMessage(v.data);
		});
		ctx.ws.addEventListener("close", () => {
			tries -= 1;
			if (tries > 0) {
				setTimeout(reconnect, reconnectInterval);
			}
		});
	}
	registerWS();
	function waitForConnection() {
		return openPromise;
	}
`

// One wait lasts from a disconnect until any later attempt opens. It keeps the
// 60-second limit, counted from the start of the wait.
const sharedWait = `	let connection;
	function awaitOpen() {
		if (connection && !connection.settled) {
			return;
		}
		const wait = { settled: false };
		wait.promise = new Promise((resolve, reject) => {
			const timeout = setTimeout(() => {
				wait.settled = true;
				reject(new Error(\`Cannot connect to the server in \${connectTimeout / 1e3} seconds\`));
			}, connectTimeout);
			wait.open = () => {
				wait.settled = true;
				clearTimeout(timeout);
				resolve();
			};
		});
		connection = wait;
	}
	function opened() {
		tries = reconnectTries;
		awaitOpen();
		connection.open();
	}
	function reconnect(reset = false) {
		if (reset) {
			tries = reconnectTries;
		}
		ctx.ws = new WebSocket(ENTRY_URL);
		registerWS();
	}
	function registerWS() {
		awaitOpen();
		if (ctx.ws.OPEN === ctx.ws.readyState) {
			opened();
		}
		ctx.ws.addEventListener("open", opened);
		ctx.ws.addEventListener("message", (v) => {
			onMessage(v.data);
		});
		ctx.ws.addEventListener("close", () => {
			awaitOpen();
			tries -= 1;
			if (tries > 0) {
				setTimeout(reconnect, reconnectInterval);
			}
		});
	}
	registerWS();
	function waitForConnection() {
		return connection.promise;
	}
`

/**
 * Makes every page of a browser-mode run wait for the socket attempt that opens,
 * not the one that was current when it began to wait.
 */
export function vitestBrowserReconnect(): Plugin {
  return {
    name: 'reef:vitest-browser-reconnect',
    transform: {
      filter: { id: /\/node_modules\/@vitest\/browser\/dist\/client\.js(?:\?|$)/ },
      handler(code) {
        // Skipping the patch would bring the failure back unnoticed, so a client
        // that no longer holds this code stops the run instead.
        if (!code.includes(perAttemptWait)) {
          throw new Error(
            'The @vitest/browser client changed. If vitest-dev/vitest#10166 is fixed, remove vitest-browser-reconnect.ts and its test; otherwise update it to the new client.',
          )
        }
        return code.replace(perAttemptWait, sharedWait)
      },
    },
  }
}
