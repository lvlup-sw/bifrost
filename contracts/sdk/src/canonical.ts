import { createHash } from "node:crypto";

/** A JSON value that has a canonical form. */
export type CanonicalValue =
  | null
  | boolean
  | number
  | string
  | readonly CanonicalValue[]
  | { readonly [member: string]: CanonicalValue };

/**
 * Why a text or a value has no canonical program form. The set is closed.
 *
 * - `encoding`: the bytes are not UTF-8.
 * - `syntax`: the text is not JSON.
 * - `duplicate-member`: an object repeats a member name. JavaScript would keep only the last one.
 * - `number-form`: a number has a fraction, an exponent or a minus zero, or is not finite.
 * - `number-range`: an integer is outside plus or minus 2^53 - 1.
 * - `nul`: a string or a member name holds U+0000.
 * - `unpaired-surrogate`: a string or a member name is not well-formed Unicode.
 * - `depth`: the value nests deeper than the limit.
 * - `value-type`: a value is not JSON, for example `undefined`, a function or a `Date`.
 */
export type CanonicalRefusal =
  | "encoding"
  | "syntax"
  | "duplicate-member"
  | "number-form"
  | "number-range"
  | "nul"
  | "unpaired-surrogate"
  | "depth"
  | "value-type";

/** The canonical bytes of a program and their digest. */
export interface CanonicalProgram {
  /** The RFC 8785 text. */
  readonly text: string;

  /** The UTF-8 bytes of `text`. These are the bytes that a host stores and hashes. */
  readonly bytes: Uint8Array;

  /** The lowercase hexadecimal SHA-256 of `bytes`. */
  readonly digest: string;
}

/** The deepest nesting of arrays and objects that the canonical form accepts. */
export const canonicalDepthLimit = 512;

/**
 * Refuses a text or a value that has no canonical form. `location` is `offset N`
 * in a text, or a JSON pointer in a value.
 */
export class CanonicalFormError extends Error {
  /** The reason, from a closed set. */
  readonly refusal: CanonicalRefusal;

  /** Where the refused token or value is. */
  readonly location: string;

  /** Creates the error for one refusal at one location. */
  constructor(refusal: CanonicalRefusal, location: string, detail: string) {
    super(`${refusal} at ${location}: ${detail}`);
    this.name = "CanonicalFormError";
    this.refusal = refusal;
    this.location = location;
  }
}

/** The largest magnitude of a program integer, 2^53 - 1. */
const largestInteger = 9007199254740991n;

/** The form rules that apply when a value is written. */
interface WriteRules {
  /** True for the program profile: safe integers only, and no U+0000. */
  readonly program: boolean;
}

/**
 * Writes the RFC 8785 text of a JSON value. Members are sorted by their UTF-16 code
 * units. Numbers use the ECMAScript form, which is the form of RFC 8785. The value
 * must be well-formed Unicode and finite.
 */
export function canonicalJson(value: CanonicalValue): string {
  const parts: string[] = [];
  writeValue(value, { program: false }, parts, "", 0);
  return parts.join("");
}

/**
 * Gives the canonical bytes and digest of a program. A text or bytes are read with
 * the strict program reader first. A value must already meet the program profile:
 * integers within plus or minus 2^53 - 1, no minus zero, and no U+0000.
 */
export function canonicalProgram(source: string | Uint8Array | CanonicalValue): CanonicalProgram {
  const value =
    typeof source === "string" || source instanceof Uint8Array ? readProgram(source) : source;
  const parts: string[] = [];
  writeValue(value, { program: true }, parts, "", 0);
  const text = parts.join("");
  const bytes = new TextEncoder().encode(text);
  return { text, bytes, digest: programDigest(bytes) };
}

/** Gives the lowercase hexadecimal SHA-256 of the bytes. */
export function programDigest(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

/**
 * Reads a program text with the program profile. It refuses what `JSON.parse`
 * would accept silently: a repeated member name, a number that is not an integer
 * in the safe range, U+0000 and an unpaired surrogate.
 */
export function readProgram(source: string | Uint8Array): CanonicalValue {
  const text = typeof source === "string" ? source : decodeUtf8(source);
  return new ProgramReader(text).readDocument();
}

/** Decodes strict UTF-8. A byte order mark is kept, so the reader refuses it as syntax. */
function decodeUtf8(bytes: Uint8Array): string {
  try {
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    throw new CanonicalFormError("encoding", "offset 0", "the bytes are not UTF-8");
  }
}

/** Escapes one member name for a JSON pointer. */
function pointerSegment(name: string): string {
  return name.replaceAll("~", "~0").replaceAll("/", "~1");
}

/** True for an object whose prototype is `Object.prototype` or null. */
function isPlainObject(value: object): boolean {
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

/** Refuses a string that is not well-formed, or that holds U+0000 under the program profile. */
function checkString(text: string, rules: WriteRules, location: string): void {
  if (!text.isWellFormed()) {
    throw new CanonicalFormError(
      "unpaired-surrogate",
      location,
      "the string is not well-formed Unicode",
    );
  }
  if (rules.program && text.includes("\u0000")) {
    throw new CanonicalFormError("nul", location, "the string holds U+0000");
  }
}

/** Refuses a number that the rules do not accept. */
function checkNumber(value: number, rules: WriteRules, location: string): void {
  if (!Number.isFinite(value)) {
    throw new CanonicalFormError("number-form", location, "the number is not finite");
  }
  if (!rules.program) {
    return;
  }
  if (!Number.isInteger(value) || Object.is(value, -0)) {
    throw new CanonicalFormError(
      "number-form",
      location,
      "a program number is an integer and not minus zero",
    );
  }
  if (!Number.isSafeInteger(value)) {
    throw new CanonicalFormError(
      "number-range",
      location,
      "a program integer is within plus or minus 2^53 - 1",
    );
  }
}

/** Appends the canonical text of one value. */
function writeValue(
  value: unknown,
  rules: WriteRules,
  parts: string[],
  location: string,
  depth: number,
): void {
  const here = location === "" ? "/" : location;
  if (value === null) {
    parts.push("null");
    return;
  }
  switch (typeof value) {
    case "boolean":
      parts.push(value ? "true" : "false");
      return;
    case "number":
      checkNumber(value, rules, here);
      parts.push(JSON.stringify(value));
      return;
    case "string":
      checkString(value, rules, here);
      parts.push(JSON.stringify(value));
      return;
    case "object":
      if (depth >= canonicalDepthLimit) {
        throw new CanonicalFormError(
          "depth",
          here,
          `the value nests deeper than ${canonicalDepthLimit}`,
        );
      }
      if (Array.isArray(value)) {
        writeArray(value, rules, parts, location, depth);
        return;
      }
      if (!isPlainObject(value)) {
        throw new CanonicalFormError("value-type", here, "the value is not a plain object");
      }
      writeObject(value as Record<string, unknown>, rules, parts, location, depth);
      return;
    default:
      throw new CanonicalFormError("value-type", here, `a ${typeof value} is not JSON`);
  }
}

/** Appends the canonical text of an array. A hole is refused, because it is not JSON. */
function writeArray(
  items: readonly unknown[],
  rules: WriteRules,
  parts: string[],
  location: string,
  depth: number,
): void {
  parts.push("[");
  for (let index = 0; index < items.length; index++) {
    if (!(index in items)) {
      throw new CanonicalFormError(
        "value-type",
        `${location}/${index}`,
        "an array hole is not JSON",
      );
    }
    if (index > 0) {
      parts.push(",");
    }
    writeValue(items[index], rules, parts, `${location}/${index}`, depth + 1);
  }
  parts.push("]");
}

/** Appends the canonical text of an object, with its members sorted by UTF-16 code units. */
function writeObject(
  members: Record<string, unknown>,
  rules: WriteRules,
  parts: string[],
  location: string,
  depth: number,
): void {
  const names = Object.keys(members).sort();
  parts.push("{");
  names.forEach((name, index) => {
    const at = `${location}/${pointerSegment(name)}`;
    checkString(name, rules, at);
    if (index > 0) {
      parts.push(",");
    }
    parts.push(JSON.stringify(name), ":");
    writeValue(members[name], rules, parts, at, depth + 1);
  });
  parts.push("}");
}

/** Sets one member of an object that the reader builds, so that `__proto__` stays an ordinary member. */
function defineMember(
  target: Record<string, CanonicalValue>,
  name: string,
  value: CanonicalValue,
): void {
  Object.defineProperty(target, name, {
    value,
    enumerable: true,
    writable: true,
    configurable: true,
  });
}

/** A strict recursive reader of one JSON text under the program profile. */
class ProgramReader {
  /** The text to read. */
  private readonly text: string;

  /** The position of the next character. */
  private position = 0;

  /** Starts a reader at the first character. */
  constructor(text: string) {
    this.text = text;
  }

  /** Reads one value and refuses anything after it except white space. */
  readDocument(): CanonicalValue {
    this.skipSpace();
    const value = this.readValue(0);
    this.skipSpace();
    if (this.position !== this.text.length) {
      this.fail("syntax", "text follows the value");
    }
    return value;
  }

  /** Throws a refusal at the current position. */
  private fail(refusal: CanonicalRefusal, detail: string, at = this.position): never {
    throw new CanonicalFormError(refusal, `offset ${at}`, detail);
  }

  /** Skips the four JSON white space characters. */
  private skipSpace(): void {
    while (this.position < this.text.length) {
      const code = this.text.charCodeAt(this.position);
      if (code !== 0x20 && code !== 0x09 && code !== 0x0a && code !== 0x0d) {
        return;
      }
      this.position++;
    }
  }

  /** Reads one value of any kind. */
  private readValue(depth: number): CanonicalValue {
    const character = this.text[this.position];
    switch (character) {
      case "{":
        return this.readObject(depth);
      case "[":
        return this.readArray(depth);
      case '"':
        return this.readString();
      case "t":
        return this.readWord("true", true);
      case "f":
        return this.readWord("false", false);
      case "n":
        return this.readWord("null", null);
      default:
        if (
          character === "-" ||
          (character !== undefined && character >= "0" && character <= "9")
        ) {
          return this.readNumber();
        }
        return this.fail(
          "syntax",
          character === undefined ? "the text ends before a value" : "a value is expected",
        );
    }
  }

  /** Reads one of the three literal words. */
  private readWord(word: string, value: CanonicalValue): CanonicalValue {
    if (!this.text.startsWith(word, this.position)) {
      this.fail("syntax", `"${word}" is expected`);
    }
    this.position += word.length;
    return value;
  }

  /** Refuses a nesting that is deeper than the limit, then moves past the opening bracket. */
  private enter(depth: number): void {
    if (depth >= canonicalDepthLimit) {
      this.fail("depth", `the value nests deeper than ${canonicalDepthLimit}`);
    }
    this.position++;
    this.skipSpace();
  }

  /** Reads an object and refuses a repeated member name. */
  private readObject(depth: number): CanonicalValue {
    this.enter(depth);
    const members: Record<string, CanonicalValue> = {};
    const names = new Set<string>();
    if (this.text[this.position] === "}") {
      this.position++;
      return members;
    }
    for (;;) {
      if (this.text[this.position] !== '"') {
        this.fail("syntax", "a member name is expected");
      }
      const start = this.position;
      const name = this.readString();
      if (names.has(name)) {
        this.fail("duplicate-member", `the member name ${JSON.stringify(name)} is repeated`, start);
      }
      names.add(name);
      this.skipSpace();
      if (this.text[this.position] !== ":") {
        this.fail("syntax", '":" is expected');
      }
      this.position++;
      this.skipSpace();
      defineMember(members, name, this.readValue(depth + 1));
      this.skipSpace();
      const separator = this.text[this.position];
      this.position++;
      if (separator === "}") {
        return members;
      }
      if (separator !== ",") {
        this.fail("syntax", '"," or "}" is expected', this.position - 1);
      }
      this.skipSpace();
    }
  }

  /** Reads an array. */
  private readArray(depth: number): CanonicalValue {
    this.enter(depth);
    const items: CanonicalValue[] = [];
    if (this.text[this.position] === "]") {
      this.position++;
      return items;
    }
    for (;;) {
      items.push(this.readValue(depth + 1));
      this.skipSpace();
      const separator = this.text[this.position];
      this.position++;
      if (separator === "]") {
        return items;
      }
      if (separator !== ",") {
        this.fail("syntax", '"," or "]" is expected', this.position - 1);
      }
      this.skipSpace();
    }
  }

  /** Reads a string, decodes its escapes, and refuses U+0000 and unpaired surrogates. */
  private readString(): string {
    const start = this.position;
    this.position++;
    let value = "";
    for (;;) {
      if (this.position >= this.text.length) {
        this.fail("syntax", "the string is not closed", start);
      }
      const code = this.text.charCodeAt(this.position);
      if (code === 0x22) {
        this.position++;
        break;
      }
      if (code < 0x20) {
        this.fail("syntax", "a control character must be escaped");
      }
      if (code === 0x5c) {
        value += this.readEscape();
        continue;
      }
      value += this.text[this.position];
      this.position++;
    }
    if (!value.isWellFormed()) {
      this.fail("unpaired-surrogate", "the string is not well-formed Unicode", start);
    }
    if (value.includes("\u0000")) {
      this.fail("nul", "the string holds U+0000", start);
    }
    return value;
  }

  /** Reads one escape sequence after a backslash. */
  private readEscape(): string {
    const letter = this.text[this.position + 1];
    this.position += 2;
    switch (letter) {
      case '"':
        return '"';
      case "\\":
        return "\\";
      case "/":
        return "/";
      case "b":
        return "\b";
      case "f":
        return "\f";
      case "n":
        return "\n";
      case "r":
        return "\r";
      case "t":
        return "\t";
      case "u": {
        const digits = this.text.slice(this.position, this.position + 4);
        if (!/^[0-9A-Fa-f]{4}$/.test(digits)) {
          this.fail("syntax", "four hexadecimal digits are expected");
        }
        this.position += 4;
        return String.fromCharCode(Number.parseInt(digits, 16));
      }
      default:
        return this.fail("syntax", "the escape is not JSON", this.position - 2);
    }
  }

  /** Reads a number token. A program number is an integer within plus or minus 2^53 - 1. */
  private readNumber(): number {
    const start = this.position;
    const pattern = /-?(?:0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?/y;
    pattern.lastIndex = start;
    const match = pattern.exec(this.text);
    if (match === null) {
      return this.fail("syntax", "a number is expected");
    }
    const token = match[0];
    this.position += token.length;
    if (match[1] !== undefined || match[2] !== undefined || token === "-0") {
      this.fail("number-form", `the number ${token} is not an integer form`, start);
    }
    const magnitude = BigInt(token.startsWith("-") ? token.slice(1) : token);
    if (magnitude > largestInteger) {
      this.fail("number-range", `the integer ${token} is outside plus or minus 2^53 - 1`, start);
    }
    return Number(token);
  }
}
