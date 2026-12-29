import test from "node:test";
import assert from "node:assert/strict";
import {
  compileProtoFiles,
  getWellKnownProtoSource,
  parseProto,
  encodeMessage,
  decodeMessage,
} from "buffers-protocol";
import {
  createServer,
  createClient,
  defineService,
  unary,
  bytes,
  Status,
} from "../dist/index.js";
import {
  addReflection,
  ServerReflection,
  ServerReflectionAlpha,
} from "../dist/reflection.js";

const name = "google/protobuf/descriptor.proto";
const schema = compileProtoFiles([
  parseProto(getWellKnownProtoSource(name), name),
]);
const descriptors = (file) =>
  encodeMessage(schema, "google.protobuf.FileDescriptorSet", { file });
const types = {
  name: "types.proto",
  package: "demo",
  syntax: "proto2",
  messageType: [
    {
      name: "Item",
      extensionRange: [{ start: 100, end: 200 }],
      field: [{ name: "name", number: 1, type: 9, label: 1 }],
    },
  ],
  enumType: [{ name: "Color", value: [{ name: "BLUE", number: 0 }] }],
};
const api = {
  name: "api.proto",
  package: "demo",
  syntax: "proto2",
  dependency: ["types.proto"],
  extension: [
    { name: "extra", extendee: ".demo.Item", number: 120, type: 9, label: 1 },
  ],
  service: [
    {
      name: "Store",
      method: [
        { name: "Get", inputType: ".demo.Item", outputType: ".demo.Item" },
      ],
    },
  ],
};

for (const reflection of [ServerReflection, ServerReflectionAlpha]) {
  test(
    reflection.name +
      " resolves service, field, enum, method, extension and dependency queries on one stream",
    async (t) => {
      const server = createServer().addService(
        defineService("demo.Store", { Get: unary(bytes, bytes) }),
        { Get: (x) => x },
      );
      addReflection(server, descriptors([types, api]));
      const client = createClient(await server.listen(), { timeoutMs: 3000 });
      t.after(async () => {
        client.close();
        await server.close(0);
      });
      const queries = [
        ["listServices", ""],
        ["fileByFilename", "api.proto"],
        ["fileContainingSymbol", "demo.Store.Get"],
        ["fileContainingSymbol", "demo.Item.name"],
        ["fileContainingSymbol", "demo.BLUE"],
        [
          "fileContainingExtension",
          { containingType: "demo.Item", extensionNumber: 120 },
        ],
        ["allExtensionNumbersOfType", "demo.Item"],
        ["fileContainingSymbol", "demo.Absent"],
        ["allExtensionNumbersOfType", "demo.Absent"],
        ["fileContainingSymbol", "demo.extra"],
      ];
      const requests = [
        {},
        ...queries.map(([key, value]) => ({
          host: "loopback",
          query: { case: key, value },
        })),
      ];
      const responses = await Array.fromAsync(
        client.bind(reflection).serverReflectionInfo(requests),
      );
      assert.equal(responses.length, requests.length);
      assert.equal(responses[1].validHost, "loopback");
      assert.equal(responses[2].originalRequest.query.value, "api.proto");
      const result = responses.map((r) => r.result.value);
      assert.equal(result[0].errorCode, Status.INVALID_ARGUMENT);
      assert.deepEqual(
        result[1].service.map((s) => s.name),
        server.serviceNames,
      );
      const files = (i) =>
        result[i].fileDescriptorProto.map(
          (data) =>
            decodeMessage(schema, "google.protobuf.FileDescriptorProto", data)
              .name,
        );
      for (const i of [2, 3, 6, 10])
        assert.deepEqual(files(i), ["api.proto", "types.proto"]);
      for (const i of [4, 5]) assert.deepEqual(files(i), ["types.proto"]);
      assert.deepEqual(result[7].extensionNumber, [120]);
      assert.equal(result[8].errorCode, Status.NOT_FOUND);
      assert.equal(result[9].errorCode, Status.NOT_FOUND);
    },
  );
}

test("reflection rejects incomplete descriptor sets at registration", () => {
  for (const files of [[], [api], [types, types]])
    assert.throws(() => addReflection(createServer(), descriptors(files)));
});
