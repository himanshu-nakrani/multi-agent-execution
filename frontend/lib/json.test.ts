import { describe, expect, it } from "vitest";
import { isJsonObject, parseJsonObject } from "@/lib/json";

describe("P1 isJsonObject", () => {
  it("accepts empty and nested objects", () => {
    expect(isJsonObject({})).toBe(true);
    expect(isJsonObject({ outer: { text: "héllo 🌍", items: [1, null] } })).toBe(true);
  });

  it.each([null, undefined, [], "text", 42, true])(
    "rejects non-object JSON value %j",
    (value) => {
      expect(isJsonObject(value)).toBe(false);
    },
  );
});

describe("P1 parseJsonObject", () => {
  it("parses an object while preserving nested unicode and arrays", () => {
    const result = parseJsonObject('{"message":"héllo 🌍","nested":{"items":[1,null,true]}}');

    expect(result).toEqual({
      message: "héllo 🌍",
      nested: { items: [1, null, true] },
    });
  });

  it("accepts an empty object", () => {
    expect(parseJsonObject("{}")).toEqual({});
  });

  it("throws SyntaxError for malformed JSON", () => {
    expect(() => parseJsonObject('{"unterminated":')).toThrow(SyntaxError);
  });

  it.each(["null", "[]", '"text"', "42", "true"])(
    "rejects valid JSON that is not an object: %s",
    (text) => {
      expect(() => parseJsonObject(text)).toThrow(
        "Expected a JSON object, not an array, string, number, or null",
      );
    },
  );
});
