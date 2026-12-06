// Application-layer codecs for the browser. They mirror server/protocols/.
// Each codec turns a frame object into socket text (encode) and back (decode).

const JsonCodec = {
  name: "json",
  encode(frame) {
    return JSON.stringify(frame);
  },
  decode(raw) {
    const data = JSON.parse(raw);
    if (!data || typeof data !== "object" || Array.isArray(data)) {
      throw new Error("frame must be a JSON object");
    }
    return data;
  },
};

// TXT1: header line "TXT1 <type>", then key=value lines, then one block per
// message record separated by an empty line. Values are percent-encoded.
// The full rules are documented in server/protocols/text_codec.py.
const TextCodec = {
  name: "text",
  VERSION: "TXT1",
  LIST_FIELDS: new Set(["online", "members", "rooms"]),
  INT_FIELDS: new Set(["seq", "after"]),
  FLOAT_FIELDS: new Set(["ts"]),
  RECORD_LIST_TYPES: new Set(["history"]),

  encodeValue(key, value) {
    if (this.LIST_FIELDS.has(key)) return value.map((item) => encodeURIComponent(String(item))).join(",");
    if (typeof value === "boolean") return value ? "1" : "0";
    return encodeURIComponent(String(value));
  },

  decodeValue(key, text) {
    if (this.LIST_FIELDS.has(key)) return text ? text.split(",").map(decodeURIComponent) : [];
    const value = decodeURIComponent(text);
    if (this.INT_FIELDS.has(key) || this.FLOAT_FIELDS.has(key)) {
      const number = Number(value);
      if (!Number.isFinite(number)) throw new Error(`field ${key} must be a number`);
      return number;
    }
    return value;
  },

  encodeBlock(fields) {
    return Object.entries(fields)
      .filter(([, value]) => value !== undefined && value !== null)
      .map(([key, value]) => `${key}=${this.encodeValue(key, value)}`);
  },

  decodeBlock(lines) {
    const fields = {};
    for (const line of lines) {
      const at = line.indexOf("=");
      const key = at > 0 ? line.slice(0, at) : "";
      if (!/^[a-z_]+$/.test(key)) throw new Error(`bad TXT1 line: ${line.slice(0, 40)}`);
      fields[key] = this.decodeValue(key, line.slice(at + 1));
    }
    return fields;
  },

  encode(frame) {
    const { type, message, messages, ...header } = frame;
    const records = messages ?? (message ? [message] : []);
    const blocks = [[`${this.VERSION} ${type}`, ...this.encodeBlock(header)]];
    for (const record of records) blocks.push(this.encodeBlock(record));
    return blocks.map((block) => block.join("\n")).join("\n\n");
  },

  decode(raw) {
    const blocks = raw.replace(/\r\n/g, "\n").replace(/^\n+|\n+$/g, "").split("\n\n");
    const headerLines = blocks[0].split("\n");
    const space = headerLines[0].indexOf(" ");
    const version = headerLines[0].slice(0, space);
    const type = headerLines[0].slice(space + 1).trim();
    if (space < 0 || version !== this.VERSION || !type) throw new Error("frame must start with 'TXT1 <type>'");

    const frame = { type, ...this.decodeBlock(headerLines.slice(1)) };
    const records = blocks.slice(1).map((block) => this.decodeBlock(block.split("\n")));
    if (this.RECORD_LIST_TYPES.has(type)) frame.messages = records;
    else if (records.length === 1) frame.message = records[0];
    else if (records.length > 1) throw new Error("only history frames may carry several messages");
    return frame;
  },
};

const CODECS = { json: JsonCodec, text: TextCodec };

if (typeof module !== "undefined") module.exports = { CODECS, JsonCodec, TextCodec };
