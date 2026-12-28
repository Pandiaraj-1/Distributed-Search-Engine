// CRA development server only. Use the same browser path as production.
const http = require("node:http");

module.exports = function setupProxy(app) {
  const value = process.env.AGENT_PORT ?? "8001";
  const port = /^[1-9][0-9]{0,4}$/.test(value) && Number(value) <= 65535 ? Number(value) : null;

  app.post("/api/ai/ask", (req, res) => {
    const unavailable = () => {
      if (!res.headersSent) res.status(503).json({ error: { code: "unavailable" } });
      else res.destroy();
    };
    res.setHeader("Cache-Control", "no-store");
    if (!port || req.originalUrl !== "/api/ai/ask") return unavailable();
    const target = http.request({
      hostname: "127.0.0.1", port, method: "POST", path: "/api/ai/ask",
      headers: {
        "Content-Type": req.headers["content-type"] || "",
        "Authorization": req.headers.authorization || "",
        "Origin": req.headers.origin || "",
      },
    }, response => {
      if (response.statusCode >= 300 && response.statusCode < 400) {
        response.resume();
        return unavailable();
      }
      res.status(response.statusCode);
      res.setHeader("Content-Type", "application/json");
      response.on("error", unavailable).pipe(res);
    });
    target.setTimeout(126000, () => target.destroy());
    target.on("error", unavailable);
    res.on("close", () => target.destroy());
    req.pipe(target);
  });
};
