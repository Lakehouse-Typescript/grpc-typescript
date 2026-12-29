import { createClient, createServer } from "@lakehouse-typescript/grpc";
import { Greeter } from "./generated/greeter_grpc.js";

const server = createServer().addService(Greeter, {
  sayHello: ({ name }) => ({ message: "Hello, " + name + "!" }),
  async *countDown({ name }) {
    for (let i = 3; i > 0; i--) yield { message: name + ", " + i };
  },
  async welcomeAll(requests) {
    const names: string[] = [];
    for await (const { name } of requests) names.push(name);
    return { message: "Welcome, " + names.join(" and ") + "!" };
  },
  async *chat(requests) {
    for await (const { name } of requests)
      yield { message: "Hi, " + name + "!" };
  },
});

const channel = createClient(await server.listen(), { timeoutMs: 3000 });
try {
  const api = channel.bind(Greeter);
  const people = [{ name: "Ada" }, { name: "Lin" }];
  console.log((await api.sayHello({ name: "Ada" })).message);
  for await (const reply of api.countDown({ name: "Ada" }))
    console.log(reply.message);
  console.log((await api.welcomeAll(people)).message);
  for await (const reply of api.chat(people)) console.log(reply.message);
} finally {
  channel.close();
  await server.close();
}
