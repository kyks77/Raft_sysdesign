"use strict";

const http = require("http");

const DEFAULT_PORT = 4101;
const DEFAULT_HOST = "127.0.0.1";

function usage() {
  console.log("Usage:");
  console.log("  node client.js get [port]");
  console.log("  node client.js set <key> <jsonValue> [port]");
  console.log("  node client.js delete <key> [port]");
  console.log("  node client.js merge <jsonObject> [port]");
  console.log("  node client.js replace <jsonObject> [port]");
  console.log("  node client.js status [port]");
}

function parseJson(value) {
  try {
    return JSON.parse(value);
  } catch (error) {
    throw new Error(`Invalid JSON value: ${value}`);
  }
}

function request(method, path, payload, port) {
  return new Promise((resolve, reject) => {
    const normalizedMethod = method.toUpperCase();
    const requestBody =
      normalizedMethod === "GET" || normalizedMethod === "HEAD" ? null : JSON.stringify(payload || {});
    const req = http.request(
      {
        host: DEFAULT_HOST,
        port,
        path,
        method: normalizedMethod,
        headers: {
          "Content-Type": "application/json"
        }
      },
      (res) => {
        let body = "";
        res.on("data", (chunk) => {
          body += chunk.toString("utf8");
        });
        res.on("end", () => {
          resolve({
            statusCode: res.statusCode || 500,
            body: body ? JSON.parse(body) : {}
          });
        });
      }
    );

    req.on("error", reject);
    if (requestBody !== null) {
      req.write(requestBody);
    }
    req.end();
  });
}

async function main() {
  const [command, firstArg, secondArg, thirdArg] = process.argv.slice(2);

  if (!command) {
    usage();
    process.exit(1);
  }

  if (command === "get") {
    const response = await request("GET", "/json", {}, Number(firstArg) || DEFAULT_PORT);
    console.log(JSON.stringify(response, null, 2));
    return;
  }

  if (command === "status") {
    const response = await request("GET", "/status", {}, Number(firstArg) || DEFAULT_PORT);
    console.log(JSON.stringify(response, null, 2));
    return;
  }

  if (command === "set") {
    const response = await request(
      "POST",
      "/json",
      {
        op: "set",
        key: firstArg,
        value: parseJson(secondArg)
      },
      Number(thirdArg) || DEFAULT_PORT
    );
    console.log(JSON.stringify(response, null, 2));
    return;
  }

  if (command === "delete") {
    const response = await request(
      "POST",
      "/json",
      {
        op: "delete",
        key: firstArg
      },
      Number(secondArg) || DEFAULT_PORT
    );
    console.log(JSON.stringify(response, null, 2));
    return;
  }

  if (command === "merge") {
    const response = await request(
      "POST",
      "/json",
      {
        op: "merge",
        value: parseJson(firstArg)
      },
      Number(secondArg) || DEFAULT_PORT
    );
    console.log(JSON.stringify(response, null, 2));
    return;
  }

  if (command === "replace") {
    const response = await request(
      "POST",
      "/json",
      {
        op: "replace",
        value: parseJson(firstArg)
      },
      Number(secondArg) || DEFAULT_PORT
    );
    console.log(JSON.stringify(response, null, 2));
    return;
  }

  usage();
  process.exit(1);
}

main().catch((error) => {
  console.error(error.message);
  process.exit(1);
});
