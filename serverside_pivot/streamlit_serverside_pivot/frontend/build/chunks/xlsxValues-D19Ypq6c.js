import { i as u } from "./index-B9HxgMZO.js";
function l(t) {
  if (t === void 0) return "text";
  if (t === "text" || t === "number") return t;
  throw new TypeError("xlsxLargeNumbers must be 'text' or 'number'");
}
function h(t, o) {
  if (typeof t == "number" && Number.isInteger(t) && Math.abs(t) >= 1e15) {
    if (o === "text") return String(t);
    const i = Number(t.toPrecision(15));
    return Number.isFinite(i) ? i : String(t);
  }
  const s = typeof t == "bigint", r = s ? String(t) : u(t) ? t.__decimal__ : null;
  if (r === null) return t;
  const c = /^([+-]?)(\d+)(?:\.(\d+))?$/.exec(r);
  if (!c) return r;
  const [, g, b, m = ""] = c, e = (b + m).replace(/^0+/, ""), f = e.replace(/0+$/, "").length > 15 || s && e.length > 15;
  if (f && o === "text") return r;
  let n = Number(r);
  if (f && e.length > 15) {
    const i = Number(e.slice(0, 15)) + (e[15] >= "5" ? 1 : 0);
    n = +`${g}${i}e${e.length - m.length - 15}`;
  }
  return Number.isFinite(n) && (n !== 0 || !e) ? n : r;
}
export {
  l as normalizeXlsxLargeNumbers,
  h as xlsxCellValue
};
