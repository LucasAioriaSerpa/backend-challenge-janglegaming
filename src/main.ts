const port = Number(process.env.PORT ?? 3000);

const server = Bun.serve({
  hostname: "0.0.0.0",
  port,
  fetch(req: Request): Response {
    const url = new URL(req.url);

    if (url.pathname === "/health/live" || url.pathname === "/") {
      return Response.json(
        {
          status: "ok",
          service: "distributed-wagering-processor",
        },
        { status: 200 },
      );
    }

    return Response.json(
      {
        code: "NOT_FOUND",
        message: "Route not implemented yet",
      },
      { status: 404 },
    );
  },
});

console.log(`Bootstrap server listening on http://0.0.0.0:${server.port}`);
