// Run with Node's built-in modules and only a loopback listener.
const assert = require("node:assert/strict");
const http = require("node:http");
const setup = require("../frontend/src/setupProxy");

async function test() {
  const agent = http.createServer((req, res) => {
    assert.equal(req.url, "/api/ai/ask");
    assert.equal(req.headers.authorization, "Bearer synthetic");
    assert.equal(req.headers.cookie, undefined);
    res.end('{"ok":true}');
  });
  let handler;
  const web = http.createServer((req, res) => {
    req.originalUrl = req.url;
    res.status = code => { res.statusCode = code; return res; };
    res.json = obj => res.end(JSON.stringify(obj));
    handler(req, res);
  });
  const listen = (server, port) => new Promise(resolve => server.listen(port, "127.0.0.1", resolve));
  await listen(web, 0);
  const request = path => fetch("http://127.0.0.1:" + web.address().port + path, {
    method: "POST", body: "{}", headers: { Authorization: "Bearer synthetic", Cookie: "private" }
  });
  const configure = () => setup({post(path, fn) {
    assert.equal(path, "/api/ai/ask");
    handler = fn;
  }});
  try {
    for (const port of [8001, 18001]) {
      await listen(agent, port);
      if (port === 8001) delete process.env.AGENT_PORT;
      else process.env.AGENT_PORT = String(port);
      configure();
      assert.deepEqual(await (await request("/api/ai/ask")).json(), {ok: true});
      assert.equal((await request("/api/ai/ask?target=other")).status, 503);
      await new Promise(resolve => agent.close(resolve));
    }
    for (const invalid of ["", "65536", "0", "https://ignored.invalid", "80/path"]) {
      process.env.AGENT_PORT = invalid;
      configure();
      assert.equal((await request("/api/ai/ask")).status, 503);
    }
    console.log("Development proxy default, alternative and invalid ports passed");
  } finally {
    web.close();
    agent.close();
  }
}

test().catch(error => {console.error(error.message); process.exitCode = 1;});
