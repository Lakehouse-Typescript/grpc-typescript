import {
  createClient,
  createServer,
  defineService,
  unary,
  clientStream,
  serverStream,
  bidi,
  type Codec,
  type MethodInput,
  type MethodOutput,
  type Handler,
  type ClientCall,
  type Handlers,
  type Client,
} from "../src/index.js";

declare const request: Codec<{ name: string }>;
declare const reply: Codec<{ result: number }>;
const service = defineService("example.Calculator", {
  size: unary(request, reply),
  sum: clientStream(request, reply),
  count: serverStream(request, reply),
  chat: bidi(request, reply),
});
const serviceName: "example.Calculator" = service.name;
const sizeHandler: Handler<typeof service.methods.size> = (input, context) => ({
  result: context.signal.aborted ? 0 : input.name.length,
});
const implementation: Handlers<typeof service> = {
  size: sizeHandler,
  async sum(input) {
    let result = 0;
    for await (const item of input) result += item.name.length;
    return { result };
  },
  count: (input) => [{ result: input.name.length }],
  async *chat(input) {
    for await (const item of input) yield { result: item.name.length };
  },
};
const server = createServer().addService(service, implementation);
const api: Client<typeof service> =
  createClient("localhost:50051").bind(service);
const input: MethodInput<typeof service.methods.chat> = { name: "Ada" };
const chat: ClientCall<typeof service.methods.chat> = api.chat;
for await (const response of chat([input])) {
  const decoded: MethodOutput<typeof service.methods.chat> = response;
  console.log(serviceName, decoded.result);
}
// @ts-expect-error A response message contains a numeric result.
const badMessage: MethodOutput<typeof service.methods.chat> = input;
void badMessage;
const size: number = (await api.size(input)).result;
const total: number = (await api.sum([input])).result;
for await (const item of api.count(input))
  console.log(size, total, item.result);
for await (const item of api.chat([input])) console.log(item.result);
// @ts-expect-error Unary calls accept one request.
await api.size([input]);
// @ts-expect-error Streaming inputs must be iterable.
await api.sum(input);
// @ts-expect-error The method has a numeric response field.
const invalid: Handlers<typeof service>["size"] = () => ({ result: "wrong" });
// @ts-expect-error Every RPC needs a handler.
server.addService(service, { size: implementation.size });
// @ts-expect-error Call options require a numeric timeout.
await api.size(input, { timeoutMs: "1s" });
// @ts-expect-error Streaming results have no .then.
api.chat([]).then(() => {});
void invalid;
