class d extends Error {
  constructor(n, i = !0) {
    super(`emitter does not support: ${n}`), this.fallbackAllowed = i, this.name = "EmitterUnsupported";
  }
}
const I = "__depth", pe = /* @__PURE__ */ new Set(["contains", "not_contains", "starts_with", "ends_with"]), Le = /* @__PURE__ */ new Set(["=", "!=", ...pe]), me = /* @__PURE__ */ new Set(["=", "!=", ">", ">=", "<", "<="]), Ce = /* @__PURE__ */ new Set(["integer", "floating", "decimal"]);
function S(e) {
  return `"${String(e).replace(/"/g, '""')}"`;
}
function K(e, n) {
  return `__c${e}__${n}`;
}
function Oe(e) {
  const n = e.measures.map((t) => t.alias), i = (e.derived || []).map((t) => t.alias), o = [];
  return (e.columnMembers || []).forEach((t, s) => e.measures.forEach((a) => o.push(K(s, a.alias)))), [...n, ...i, ...o];
}
function ye(e) {
  const n = [];
  return (e.columnMembers || []).forEach((i, o) => e.measures.forEach((t) => n.push(K(o, t.alias)))), [...e.measures.map((i) => i.alias), ...n];
}
function v(e, n) {
  if (e == null) return "NULL";
  if (typeof e == "boolean") return e ? "TRUE" : "FALSE";
  if (typeof e == "number") {
    if (!Number.isFinite(e)) throw new d(`non-finite number ${e}`);
    return n && n.family === "decimal" ? `CAST('${e}' AS ${n.sqlType})` : String(e);
  }
  if (typeof e == "bigint") return e.toString();
  if (typeof e == "string") {
    const i = `'${e.replace(/'/g, "''")}'`;
    return n && Ce.has(n.family) ? `CAST(${i} AS ${n.sqlType})` : i;
  }
  throw new d(`literal ${JSON.stringify(e)}`);
}
function H(e, n) {
  return e == null ? `CAST(NULL AS ${n.sqlType})` : `CAST(${v(e, n)} AS ${n.sqlType})`;
}
function J(e, n) {
  if ("conditions" in e) {
    const $ = String(e.op).toLowerCase();
    if ($ !== "and" && $ !== "or") throw new d(`filter group operator ${e.op}`);
    const r = (e.conditions || []).map((m) => J(m, n));
    if (r.length === 0) throw new d("empty filter group");
    return `(${r.join($ === "and" ? " AND " : " OR ")})`;
  }
  const i = String(e.field), o = n[i];
  if (!o) throw new d(`unknown column ${i}`);
  const t = S(i), s = String(e.op), a = e.caseSensitive !== !1, l = e.value;
  if (pe.has(s)) {
    if (typeof l != "string") throw new d(`${s} needs a string`);
    const $ = a ? t : `lower(${t})`, r = v(a ? l : l.toLowerCase(), void 0), m = {
      contains: `contains(${$}, ${r})`,
      not_contains: `NOT contains(${$}, ${r})`,
      starts_with: `starts_with(${$}, ${r})`,
      ends_with: `ends_with(${$}, ${r})`
    }[s];
    return `(${t} IS NOT NULL AND COALESCE(${m}, FALSE))`;
  }
  if (s === "between") {
    const [$, r] = Array.isArray(l) ? l : [];
    return $ == null || r === null || r === void 0 ? "FALSE" : `(${t} IS NOT NULL AND ${t} >= ${v($, o)} AND ${t} <= ${v(r, o)})`;
  }
  if (me.has(s))
    return l == null ? "FALSE" : !a && Le.has(s) && typeof l == "string" && o.family === "string" ? `(${t} IS NOT NULL AND lower(${t}) ${s} ${v(l.toLowerCase(), void 0)})` : `(${t} IS NOT NULL AND ${t} ${s} ${v(l, o)})`;
  if (s === "in" || s === "not_in") {
    const $ = Array.isArray(l) ? l : [l], r = $.filter((p) => p != null), m = r.length !== $.length, _ = r.map((p) => v(p, o)).join(", ");
    if (s === "in") {
      const p = r.length ? `${t} IN (${_})` : "FALSE";
      return m ? `(${p} OR ${t} IS NULL)` : `(${p})`;
    }
    if (!r.length) return m ? `(${t} IS NOT NULL)` : "TRUE";
    const h = `COALESCE(${t} NOT IN (${_}), FALSE)`;
    return m ? `(${h} AND ${t} IS NOT NULL)` : `(${h} OR ${t} IS NULL)`;
  }
  if (s === "is_empty" || s === "is_not_empty") {
    const $ = n[e.field], r = $ && $.family === "string" ? `(${t} IS NULL OR trim(${t}) = '')` : `(${t} IS NULL)`;
    return s === "is_empty" ? r : `(NOT ${r})`;
  }
  if (s === "is_null") return `(${t} IS NULL)`;
  if (s === "is_not_null") return `(${t} IS NOT NULL)`;
  throw new d(`operator ${s}`);
}
function Ne(e) {
  const n = /^DECIMAL\(\s*(\d+)\s*,\s*(\d+)\s*\)$/i.exec(e.trim());
  return n ? { precision: Number(n[1]), scale: Number(n[2]) } : null;
}
function Ae(e, n) {
  return n + Math.min(12, Math.max(0, 38 - e));
}
function le(e) {
  return `1${"0".repeat(e)}`;
}
function Ie(e, n, i) {
  const o = Ae(n, i), t = o - i, s = le(t), a = le(o), l = `CAST(REPLACE(CAST(SUM(${e}) AS VARCHAR), '.', '') AS HUGEINT)`, $ = `CAST(NULLIF(COUNT(${e}), 0) AS HUGEINT)`, r = `ABS(${l})`, m = `divide(${r}, ${$})`, h = `(${`mod(${r}, ${$})`} * CAST('${s}' AS HUGEINT))`, p = `divide(${h}, ${$})`, u = `mod(${h}, ${$})`, N = `(${m} * CAST('${s}' AS HUGEINT) + ${p} + CASE WHEN ${u} * CAST(2 AS HUGEINT) >= ${$} THEN CAST(1 AS HUGEINT) ELSE CAST(0 AS HUGEINT) END)`, O = `(CASE WHEN ${l} < CAST(0 AS HUGEINT) AND ${N} > CAST(0 AS HUGEINT) THEN '-' ELSE '' END)`, C = o === 0 ? `(${O} || CAST(${N} AS VARCHAR))` : `(${O} || CAST(divide(${N}, CAST('${a}' AS HUGEINT)) AS VARCHAR) || '.' || LPAD(CAST(mod(${N}, CAST('${a}' AS HUGEINT)) AS VARCHAR), ${o}, '0'))`;
  return `(CASE WHEN COUNT(${e}) = 0 THEN NULL ELSE CAST(${C} AS DECIMAL(38, ${o})) END)`;
}
function be(e, n, i) {
  const o = e.measures.find((a) => a.alias === n);
  if (!o || !o.field) return;
  const t = i[o.field];
  if (!t || t.family !== "decimal") return;
  const s = Ne(t.sqlType);
  if (!s) return t;
  if (o.agg === "avg")
    return { family: "decimal", sqlType: `DECIMAL(38, ${Ae(s.precision, s.scale)})` };
  if (o.agg === "sum")
    return { family: "decimal", sqlType: `DECIMAL(38, ${s.scale})` };
  if (o.agg === "min" || o.agg === "max") return t;
}
function ce(e, n, i) {
  const o = (a) => n ? `CASE WHEN ${n} THEN ${S(a)} END` : S(a);
  if (!e.field) {
    if (e.agg !== "count") throw new d(`${e.agg} without a field`);
    return n ? `COUNT(CASE WHEN ${n} THEN 1 END)` : "COUNT(*)";
  }
  const t = o(e.field), s = `CAST(${t} AS DOUBLE)`;
  switch (e.agg) {
    // Typed as Ibis types it: an integer sum is BIGINT (DuckDB would widen it to HUGEINT).
    case "sum":
      return i[e.field] && i[e.field].family === "integer" ? `CAST(SUM(${t}) AS BIGINT)` : `SUM(${t})`;
    case "count":
      return `COUNT(${t})`;
    case "avg": {
      const a = i[e.field], l = a && a.family === "decimal" ? Ne(a.sqlType) : null;
      return l ? Ie(t, l.precision, l.scale) : `AVG(${t})`;
    }
    case "min":
      return `MIN(${t})`;
    case "max":
      return `MAX(${t})`;
    case "count_distinct":
      return `COUNT(DISTINCT ${t})`;
    case "median":
      return `QUANTILE_CONT(${s}, 0.5)`;
    case "stddev":
      return `STDDEV_SAMP(${s})`;
    case "variance":
      return `VAR_SAMP(${s})`;
    case "percentile":
      if (typeof e.q != "number") throw new d("percentile without q");
      return `QUANTILE_CONT(${s}, ${e.q})`;
    case "weighted_avg": {
      if (!e.weight) throw new d("weighted_avg without a weight");
      const a = o(e.weight), l = `(${t}) IS NOT NULL AND (${a}) IS NOT NULL`, $ = `SUM(CASE WHEN ${l} THEN CAST(${t} AS DOUBLE) * CAST(${a} AS DOUBLE) END)`, r = `SUM(CASE WHEN ${l} THEN CAST(${a} AS DOUBLE) END)`;
      return `CASE WHEN COALESCE(${r}, 0) = 0 THEN NULL ELSE ${$} / ${r} END`;
    }
    case "first":
    case "last": {
      if (!e.orderBy) throw new d(`${e.agg} without an order field`);
      const a = o(e.orderBy);
      return `${e.agg.toUpperCase()}(${t} ORDER BY ${a} ASC, ${t} ASC) FILTER (WHERE (${t}) IS NOT NULL AND (${a}) IS NOT NULL)`;
    }
    case "array_agg": {
      if (!e.orderBy) return `ARRAY_AGG(${t} ORDER BY ${t} ASC) FILTER (WHERE (${t}) IS NOT NULL)`;
      const a = o(e.orderBy);
      return `ARRAY_AGG(${t} ORDER BY ${a} ASC, ${t} ASC) FILTER (WHERE (${t}) IS NOT NULL AND (${a}) IS NOT NULL)`;
    }
    default:
      throw new d(`aggregation ${e.agg}`);
  }
}
function he(e, n, i) {
  return e.map((o, t) => n[t] === null || n[t] === void 0 ? `${S(o)} IS NULL` : `${S(o)} IS NOT DISTINCT FROM ${H(n[t], i[o])}`).join(" AND ");
}
function X(e, n, i, o, t, s = null) {
  const a = ($) => X(e, $, i, o, t, s), l = n.args;
  switch (n.op) {
    case "null":
      return "CAST(NULL AS DOUBLE)";
    case "num":
      return `CAST(${Number(l[0])} AS DOUBLE)`;
    case "ref": {
      const $ = e.measures.find((r) => r.alias === l[0]);
      if (!$) throw new d(`formula over unknown measure ${String(l[0])}`);
      return `CAST(${V(e, $, i, o, t, s)} AS DOUBLE)`;
    }
    case "round":
      return `ROUND(${a(l[0])}, ${Number(l[1])})`;
    case "pow": {
      const $ = Number(l[1]);
      let r = a(l[0]);
      return Number.isInteger($) || (r = `(CASE WHEN ${r} < 0 THEN NULL ELSE ${r} END)`), $ < 0 && (r = `(CASE WHEN ${r} = 0 THEN NULL ELSE ${r} END)`), `POWER(${r}, CAST(${$} AS DOUBLE))`;
    }
    case "+":
    case "-":
    case "*":
      return `(${a(l[0])} ${n.op} ${a(l[1])})`;
    case "/":
      return `(CASE WHEN ${a(l[1])} = 0 THEN NULL ELSE ${a(l[0])} / ${a(l[1])} END)`;
    case "neg":
      return `(-${a(l[0])})`;
    case "abs":
      return `ABS(${a(l[0])})`;
    case "ceil":
      return `CEIL(${a(l[0])})`;
    case "floor":
      return `FLOOR(${a(l[0])})`;
    case "trunc":
      return `TRUNC(${a(l[0])})`;
    case "min":
    case "max": {
      const $ = l.map(a);
      return `(CASE WHEN ${$.map((r) => `${r} IS NULL`).join(" OR ")} THEN NULL ELSE ${n.op === "min" ? "LEAST" : "GREATEST"}(${$.join(", ")}) END)`;
    }
    default:
      throw new d(`formula operator ${n.op}`);
  }
}
function V(e, n, i, o, t, s = null) {
  if (n.agg === "formula") {
    const u = X(e, n.expr, i, o, t, s);
    return `(CASE WHEN isnan(${u}) OR isinf(${u}) THEN NULL ELSE ${u} END)`;
  }
  if (n.agg !== "member") return ce(n, i, o);
  const a = e.unpivot;
  if (!a) throw new d("member aggregation without a measure axis");
  const $ = a.members.some((u) => u.agg === "array_agg") ? `${o[a.value].sqlType}[]` : o[a.value].sqlType, r = (e.columns || []).indexOf(a.label), m = s !== null && r >= 0 ? s[r] : void 0;
  if (m !== void 0 && (t = [...t, a.label]), !t.includes(a.label)) return `MIN(CAST(NULL AS ${$}))`;
  const _ = { family: "string", sqlType: "VARCHAR" }, h = m === void 0 ? a.members : a.members.filter((u) => u.label === m);
  if (m !== void 0 && !h.length) return `MIN(CAST(NULL AS ${$}))`;
  const p = h.map((u) => {
    const N = `${S(a.label)} = ${H(u.label, _)}`, O = {
      alias: u.label,
      agg: String(u.agg),
      field: u.field,
      weight: u.weight,
      q: u.q,
      orderBy: u.orderBy
    }, C = i ? `(${N}) AND (${i})` : N;
    if (u.agg === "formula") {
      const w = X(e, u.expr, C, o, t, s);
      return [N, `CAST((CASE WHEN isnan(${w}) OR isinf(${w}) THEN NULL ELSE ${w} END) AS ${$})`];
    }
    return [N, `CAST(${ce(O, C, o)} AS ${$})`];
  });
  return m !== void 0 ? p[0][1] : `CASE ${p.map(([u, N]) => `WHEN BOOL_OR(${u}) THEN ${N}`).join(" ")} ELSE CAST(NULL AS ${$}) END`;
}
const M = "[\\t\\n\\f\\r ]*", $e = `^${M}([0-9]+(?:\\.[0-9]+)?)${M}([A-Za-z])${M}$`, Re = `^${M}([0-9]{4})-([0-9]{2})-([0-9]{2})${M}$`, ue = `^${M}([A-Za-z]+)[\\t\\n\\f\\r ]+([0-9]{4})${M}$`, Ue = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
function De(e) {
  const n = (p, u) => `NULLIF(regexp_extract(${e}, '${p}', ${u}), '')`, i = `CAST(${n($e, 1)} AS DOUBLE)`, t = `CASE ${`lower(${n($e, 2)})`} WHEN 'd' THEN 1.0 WHEN 'w' THEN 7.0 WHEN 'm' THEN 30.4375 WHEN 'y' THEN 365.25 END`, [s, a, l] = [1, 2, 3].map((p) => `CAST(${n(Re, p)} AS DOUBLE)`), $ = `((${s} - 1970.0) * 365.25 + (${a} - 1.0) * 30.4375 + ${l})`, r = `CAST(${n(ue, 2)} AS DOUBLE)`, _ = `CASE ${`substr(lower(${n(ue, 1)}), 1, 3)`} ${Ue.map((p, u) => `WHEN '${p}' THEN ${u + 1}.0`).join(" ")} END`, h = `((${r} - 1970.0) * 365.25 + (${_} - 1.0) * 30.4375)`;
  return `CAST(CASE WHEN ${i} IS NOT NULL AND (${t}) IS NOT NULL THEN ${i} * (${t}) WHEN ${s} IS NOT NULL THEN ${$} WHEN ${h} IS NOT NULL THEN ${h} END AS DOUBLE)`;
}
function fe(e, n, i, o) {
  const t = e.measures.filter((s) => !i || i.has(s.alias)).map((s) => `${V(e, s, null, n, o)} AS ${S(s.alias)}`);
  return i || (e.columnMembers || []).forEach((s, a) => {
    const l = he(e.columns || [], s, n);
    e.measures.forEach(($) => t.push(
      // a cell fixes its column members (REQ-DIM-006)
      `${V(e, $, l, n, o, s)} AS ${S(K(a, $.alias))}`
    ));
  }), t;
}
function Se(e) {
  return JSON.stringify(e);
}
function ve(e) {
  if (e.subtotals === "none")
    return [.../* @__PURE__ */ new Set([0, e.rows.length])].map((t) => ({ depth: t, keys: e.rows.slice(0, t), visibleParents: null }));
  const n = e.expanded === void 0 || e.expanded === null ? null : e.expanded.map((t) => [...t]), i = n ? new Set(n.map(Se)) : null, o = [];
  for (let t = 0; t <= e.rows.length; t++) {
    let s = null;
    n && t > 1 && (s = n.filter((a) => a.length === t - 1 && Array.from({ length: t - 2 }, (l, $) => $ + 1).every((l) => i.has(Se(a.slice(0, l))))), s.length === 0) || o.push({ depth: t, keys: e.rows.slice(0, t), visibleParents: s });
  }
  return o;
}
function G(e, n, i, o) {
  return i.map((t, s) => `${e}.${S(t)} IS NOT DISTINCT FROM ${n}.${S(i[s])}`).join(" AND ");
}
function de(e, n) {
  return e == null ? n ? "UNBOUNDED PRECEDING" : "UNBOUNDED FOLLOWING" : e === 0 ? "CURRENT ROW" : e < 0 ? `${-e} PRECEDING` : `${e} FOLLOWING`;
}
function ge(e, n) {
  const i = { ...n.columns }, o = [];
  let t = S(n.table);
  (e.categories || []).forEach((l, $) => {
    if (i[l.name]) throw new d(`category ${l.name} collides with a column`);
    const r = [...l.rules.map((u) => u.label), l.fallback];
    let m;
    if (r.every((u) => typeof u == "string")) m = { family: "string", sqlType: "VARCHAR" };
    else if (r.every((u) => typeof u == "number" && Number.isInteger(u))) m = { family: "integer", sqlType: "BIGINT" };
    else if (r.every((u) => typeof u == "number")) m = { family: "floating", sqlType: "DOUBLE" };
    else throw new d(`category ${l.name} mixes label types`);
    const _ = l.rules.map((u) => `WHEN ${J(u.when, i)} THEN ${H(u.label, m)}`), h = _.length ? `CASE ${_.join(" ")} ELSE ${H(l.fallback, m)} END` : H(l.fallback, m), p = `__cat${$}`;
    o.push(`${p} AS (SELECT *, ${h} AS ${S(l.name)} FROM ${t})`), t = p, i[l.name] = m;
  });
  const s = e.unpivot;
  if (s) {
    const l = [s.label, s.value, s.key];
    if (new Set(l).size !== 3 || l.some((u) => !u || i[u]))
      throw new d("measure axis columns collide with a column");
    const $ = s.members.filter((u) => u.field !== null && u.field !== void 0);
    $.forEach((u) => {
      if (!i[u.field]) throw new d(`unknown column ${u.field}`);
    });
    const r = new Set($.map((u) => i[u.field].family)), _ = [...r].every((u) => u === "integer" || u === "floating" || u === "decimal") ? { family: "floating", sqlType: "DOUBLE" } : r.size === 1 ? i[$[0].field] : { family: "string", sqlType: "VARCHAR" }, h = { family: "string", sqlType: "VARCHAR" }, p = s.members.map((u) => {
      const N = u.field === null || u.field === void 0, O = N ? `CAST(NULL AS ${_.sqlType})` : `CAST(${S(u.field)} AS ${_.sqlType})`, C = s.dropNulls && !N ? ` WHERE ${S(u.field)} IS NOT NULL` : "";
      return `SELECT *, ${H(u.label, h)} AS ${S(s.label)}, ${O} AS ${S(s.value)}, CAST(${u.order} AS BIGINT) AS ${S(s.key)} FROM ${t}${C}`;
    });
    o.push(`__axis AS (${p.join(" UNION ALL ")})`), t = "__axis", i[s.label] = h, i[s.value] = _, i[s.key] = { family: "integer", sqlType: "BIGINT" };
  }
  const a = e.ragged;
  if (a) {
    a.fields.forEach((p) => {
      if (!i[p]) throw new d(`unknown column ${p}`);
    });
    const l = i[a.fields[0]], r = a.fields.every((p) => i[p].sqlType === l.sqlType) ? l : l.family === "integer" ? { family: "integer", sqlType: "BIGINT" } : l.family === "floating" ? { family: "floating", sqlType: "DOUBLE" } : l.family === "string" ? { family: "string", sqlType: "VARCHAR" } : (() => {
      throw new d("ragged hierarchy fields of different types");
    })(), m = a.fields.map((p) => {
      const u = S(p), N = [`${u} IS NOT NULL`];
      return i[p].family === "floating" && N.push(`NOT isnan(${u})`), a.missing ? a.missing.length && N.push(`${u} NOT IN (${a.missing.map((O) => H(O, i[p])).join(", ")})`) : i[p].family === "string" && N.push(`${u} <> ''`), `COALESCE(${N.join(" AND ")}, FALSE)`;
    }), _ = m.map((p, u) => m.slice(0, u + 1).map((N) => `CAST(${N} AS BIGINT)`).join(" + ")), h = [];
    a.fields.forEach((p, u) => {
      const N = u + 1, O = a.fields.map((C, w) => `WHEN ${m[w]} AND ${_[w]} = ${N}`);
      h.push(`CASE ${O.map((C, w) => `${C} THEN CAST(${S(a.fields[w])} AS ${r.sqlType})`).join(" ")} END AS ${S(`__rag${N}`)}`), h.push(`CASE ${O.map((C, w) => `${C} THEN CAST(${w} AS BIGINT)`).join(" ")} END AS ${S(`__ragf${N}`)}`), i[`__rag${N}`] = r, i[`__ragf${N}`] = { family: "integer", sqlType: "BIGINT" };
    }), h.push(`${_[_.length - 1]} AS ${S("__ragn")}`), i.__ragn = { family: "integer", sqlType: "BIGINT" }, o.push(`__ragged AS (SELECT *, ${h.join(", ")} FROM ${t})`), t = "__ragged";
  }
  return { ctes: o, relation: t, columns: i };
}
function He(e, n) {
  const i = e.columns || [];
  if (!i.length) throw new d("column members without column dimensions");
  const o = ge(e, n);
  i.forEach(($) => {
    if (!o.columns[$]) throw new d(`unknown column ${$}`);
  });
  const t = (e.filters || []).map(($) => J($, o.columns)), s = i.map(S).join(", "), a = i.map(($) => `(${S($)} IS NULL) ASC, ${S($)} ASC`).join(", ");
  return `${o.ctes.length ? `WITH ${o.ctes.join(", ")} ` : ""}SELECT DISTINCT ${s} FROM ${o.relation}${t.length ? ` WHERE ${t.join(" AND ")}` : ""} ORDER BY ${a}`;
}
function Fe(e, n) {
  var re;
  const i = ge(e, n), { columns: o } = i, t = e.rows, s = (c) => {
    if (!o[c]) throw new d(`unknown column ${c}`);
  };
  t.forEach(s), (e.columns || []).forEach(s);
  const a = [...i.ctes], l = (e.filters || []).map((c) => J(c, o));
  a.push(`__e0 AS (SELECT * FROM ${i.relation}${l.length ? ` WHERE ${l.join(" AND ")}` : ""})`);
  const $ = /* @__PURE__ */ new Map();
  for (const c of e.measureFilters || []) {
    const E = `${c.level}:${c.cells ? 1 : 0}`;
    $.set(E, [...$.get(E) || [], c]);
  }
  const r = [];
  [...$.keys()].sort((c, E) => {
    const [f, g] = c.split(":").map(Number), [A, T] = E.split(":").map(Number);
    return f - A || g - T;
  }).forEach((c) => {
    const E = $.get(c), [f, g] = c.split(":").map(Number), A = t.slice(0, f), T = g ? [...A, ...e.columns || []] : A, L = new Set(E.map((D) => D.measure)), B = E.map((D) => {
      if (!me.has(D.op)) throw new d(`measure filter ${D.op}`);
      return D.value === null || D.value === void 0 ? "FALSE" : `${S(D.measure)} ${D.op} ${v(D.value, be(e, D.measure, o))}`;
    }), R = `__mf${f}${g ? "c" : ""}`, U = S(A[A.length - 1]), W = e.ragged ? `(SELECT * FROM __e0 WHERE ${U} IS NOT NULL)` : "__e0";
    a.push(`${R} AS (SELECT * FROM (SELECT ${T.map(S).join(", ")}, ${fe(e, o, L, T).join(", ")} FROM ${W} GROUP BY ${T.map(S).join(", ")}) WHERE ${B.join(" AND ")})`);
    const ae = `EXISTS (SELECT 1 FROM ${R} g WHERE ${G("e", "g", T)})`;
    r.push(e.ragged ? `(e.${U} IS NULL OR ${ae})` : ae);
  }), a.push(`__e AS (SELECT * FROM __e0 e${r.length ? ` WHERE ${r.join(" AND ")}` : ""})`);
  const m = e.totals === "all_data" ? "__e0" : "__e", _ = ye(e), h = ve(e), p = {};
  h.forEach((c) => {
    const E = c.keys, f = [];
    if (e.ragged && E.length && f.push(`a.${S(E[E.length - 1])} IS NOT NULL`), e.totals === "all_data" && E.length && f.push(`EXISTS (SELECT 1 FROM __e v WHERE ${G("a", "v", E)})`), c.visibleParents) {
      const L = E.slice(0, -1), B = c.visibleParents.map((R) => `(${R.map((U, W) => H(U, o[L[W]])).join(", ")})`);
      a.push(`__vp${c.depth} (${L.map((R, U) => S(`k${U}`)).join(", ")}) AS (VALUES ${B.join(", ")})`), f.push(`EXISTS (SELECT 1 FROM __vp${c.depth} p WHERE ${L.map((R, U) => `a.${S(R)} IS NOT DISTINCT FROM p.${S(`k${U}`)}`).join(" AND ")})`);
    }
    const g = `SELECT ${[...E.map(S), ...fe(e, o, void 0, E)].join(", ")} FROM ${m}${E.length ? ` GROUP BY ${E.map(S).join(", ")}` : ""}`, A = [
      ...t.map((L) => E.includes(L) ? `a.${S(L)}` : `CAST(NULL AS ${o[L].sqlType}) AS ${S(L)}`),
      ..._.map((L) => `a.${S(L)}`),
      `CAST(${c.depth} AS SMALLINT) AS ${I}`
    ], T = `__lvl${c.depth}`;
    p[c.depth] = T, a.push(`${T} AS (SELECT ${A.join(", ")} FROM (${g}) a${f.length ? ` WHERE ${f.join(" AND ")}` : ""})`);
  });
  const u = [...t, ..._, I].map(S).join(", ");
  a.push(`__tree AS (${h.map((c) => `SELECT ${u} FROM ${p[c.depth]}`).join(" UNION ALL ")})`);
  const N = e.sort || [], O = new Set(e.measures.map((c) => c.alias)), C = [...new Set(N.filter((c) => !t.includes(c.field) && O.has(c.field)).map((c) => c.field))];
  let w = "__tree";
  if (C.length) {
    const c = [], E = [];
    for (let f = 1; f <= t.length; f++) {
      const g = p[f];
      C.forEach((A) => {
        const T = S(`__sort${f}_${A}`);
        E.push(g ? `s${f}.${S(A)} AS ${T}` : `NULL AS ${T}`);
      }), g && c.push(`LEFT JOIN ${g} s${f} ON ${G("u", `s${f}`, t.slice(0, f))}`);
    }
    a.push(`__sorted AS (SELECT u.*, ${E.join(", ")} FROM __tree u ${c.join(" ")})`), w = "__sorted";
  }
  const j = N.map((c, E) => ({ s: c, n: E })).filter(({ s: c }) => Array.isArray(c.member));
  if (j.length) {
    const c = [], E = [];
    for (let f = 1; f <= t.length; f++) {
      const g = t.slice(0, f).map(S).join(", "), A = j.map(({ s: T, n: L }) => {
        const B = e.measures.find((W) => W.alias === T.field);
        if (!B) throw new d(`cell sort on unknown measure ${T.field}`);
        const R = S(`__cell${f}_${L}`);
        E.push(`c${f}.${R} AS ${R}`);
        const U = he(e.columns || [], T.member, o);
        return `${V(e, B, U, o, t.slice(0, f), T.member)} AS ${R}`;
      });
      c.push(`LEFT JOIN (SELECT ${g}, ${A.join(", ")} FROM ${m} GROUP BY ${g}) c${f} ON ${G("t", `c${f}`, t.slice(0, f))}`);
    }
    a.push(`__cells AS (SELECT t.*, ${E.join(", ")} FROM ${w} t ${c.join(" ")})`), w = "__cells";
  }
  const y = N.filter((c) => t.includes(c.field) && typeof c.semantic == "string");
  if (y.length) {
    const c = y.map((E) => `${De(`t.${S(E.field)}`)} AS ${S(`__key${t.indexOf(E.field) + 1}`)}`);
    a.push(`__semantic AS (SELECT t.*, ${c.join(", ")} FROM ${w} t)`), w = "__semantic";
  }
  const F = N.filter((c) => t.includes(c.field) && typeof c.by == "string");
  if (F.length) {
    const c = [], E = [];
    F.forEach((f) => {
      const g = t.indexOf(f.field) + 1, A = t.slice(0, g).map(S).join(", "), T = S(`__key${g}`);
      E.push(`k${g}.${T} AS ${T}`), c.push(`LEFT JOIN (SELECT ${A}, MIN(${S(f.by)}) AS ${T} FROM ${m} GROUP BY ${A}) k${g} ON ${G("t", `k${g}`, t.slice(0, g))}`);
    }), a.push(`__keyed AS (SELECT t.*, ${E.join(", ")} FROM ${w} t ${c.join(" ")})`), w = "__keyed";
  }
  const b = [];
  if (e.subtotals === "none") {
    const c = t.length;
    b.push(`(CASE WHEN ${I} = 0 THEN 1 ELSE 0 END) ASC`);
    const E = /* @__PURE__ */ new Set();
    N.forEach((f, g) => {
      let A;
      !t.includes(f.field) && Array.isArray(f.member) ? A = S(`__cell${c}_${g}`) : t.includes(f.field) ? typeof f.by == "string" || typeof f.semantic == "string" ? A = S(`__key${t.indexOf(f.field) + 1}`) : (A = S(f.field), f.absolute || E.add(f.field)) : A = S(`__sort${c}_${f.field}`), f.absolute && (A = `abs(${A})`), b.push(`(${A} IS NULL) ${f.nullsFirst ? "DESC" : "ASC"}`, `${A} ${f.desc ? "DESC" : "ASC"}`);
    }), t.forEach((f) => {
      E.has(f) || b.push(`(${S(f)} IS NULL) ASC`, `${S(f)} ASC`);
    });
  }
  e.subtotals !== "none" && t.forEach((c, E) => {
    const f = E + 1;
    b.push(`(CASE WHEN ${I} >= ${f} THEN 1 ELSE 0 END) ${e.subtotals === "after" ? "DESC" : "ASC"}`);
    let g = !1;
    N.forEach((A, T) => {
      let L;
      if (!t.includes(A.field) && Array.isArray(A.member)) L = S(`__cell${f}_${T}`);
      else if (!t.includes(A.field)) L = S(`__sort${f}_${A.field}`);
      else if (A.field === c && (typeof A.by == "string" || typeof A.semantic == "string")) L = S(`__key${f}`);
      else if (A.field === c)
        L = S(c), g = !0;
      else return;
      A.absolute && (L = `abs(${L})`), b.push(`(${L} IS NULL) ${A.nullsFirst ? "DESC" : "ASC"}`, `${L} ${A.desc ? "DESC" : "ASC"}`);
    }), g || b.push(`(${S(c)} IS NULL) ASC`, `${S(c)} ASC`);
  });
  const k = e.derived || [], Q = [...t, ...Oe(e), I].map(S).join(", "), P = e.window || {}, Z = Number(P.offset || 0), q = P.limit === null || P.limit === void 0 ? null : Number(P.limit), ee = `${q !== null ? ` LIMIT ${q}` : ""}${Z || q !== null ? ` OFFSET ${Z}` : ""}`, te = b.length ? b.join(", ") : "1";
  if (!k.length) {
    if ((re = e.resultFilters) != null && re.length) throw new d("result filters require a derived measure");
    return `WITH ${a.join(`,
`)}
SELECT ${Q} FROM ${w} ORDER BY ${te}${ee}`;
  }
  const _e = t.map((c, E) => `CASE WHEN ${I} > ${E + 1} THEN ${S(c)} ELSE NULL END AS ${S(`__p${E}`)}`);
  a.push(`__ordered AS (SELECT *, ROW_NUMBER() OVER (ORDER BY ${te}) AS __ord, ${[..._e, "0 AS __one"].join(", ")} FROM ${w})`);
  const ne = [...new Set(k.filter((c) => c.func === "percent_of_total").map((c) => c.of))];
  let oe = "__ordered o";
  ne.length && (a.push(`__gt AS (SELECT ${ne.map((c) => `${S(c)} AS ${S(`__gt_${c}`)}`).join(", ")} FROM __ordered WHERE ${I} = 0)`), oe = "__ordered o CROSS JOIN __gt");
  const ie = [I, ...t.map((c, E) => S(`__p${E}`))].join(", "), we = k.map((c) => {
    const E = S(c.of);
    switch (c.func) {
      case "ratio": {
        const f = S(String(c.of2)), g = c.nullValue === null || c.nullValue === void 0 ? "CAST(NULL AS DOUBLE)" : `CAST(${c.nullValue} AS DOUBLE)`;
        return `CASE WHEN ${f} IS NULL OR ${f} = 0 THEN ${g} ELSE CAST(${E} AS DOUBLE) / CAST(${f} AS DOUBLE) END`;
      }
      case "percent_of_total": {
        const f = S(`__gt_${c.of}`);
        return `CASE WHEN ${f} IS NULL OR ${f} = 0 THEN CAST(NULL AS DOUBLE) ELSE CAST(${E} AS DOUBLE) / CAST(${f} AS DOUBLE) END`;
      }
      case "percent_of_parent": {
        const f = [
          `p.${I} = o.${I} - 1`,
          ...t.map((g, A) => `p.${S(g)} IS NOT DISTINCT FROM o.${S(`__p${A}`)}`)
        ].join(" AND ");
        return `CAST(${E} AS DOUBLE) / NULLIF(CAST((SELECT p.${E} FROM __ordered p WHERE ${f}) AS DOUBLE), 0)`;
      }
      case "rank":
      case "dense_rank": {
        const f = c.func === "rank" ? "RANK" : "DENSE_RANK", g = c.desc === !1 ? "ASC" : "DESC";
        return `CASE WHEN ${E} IS NULL THEN NULL ELSE CAST(${f}() OVER (PARTITION BY ${ie} ORDER BY (${E} IS NULL) ASC, ${E} ${g}) AS BIGINT) END`;
      }
      case "cumulative":
      case "moving_avg": {
        const [f, g] = c.frame ? [c.frame[0], c.frame[1]] : [null, 0], A = `ROWS BETWEEN ${de(f, !0)} AND ${de(g, !1)}`;
        return `${c.func === "cumulative" ? `SUM(${E})` : `AVG(CAST(${E} AS DOUBLE))`} OVER (PARTITION BY ${ie} ORDER BY __ord ${A})`;
      }
      default:
        throw new d(`derived measure ${c.func}`);
    }
  });
  a.push(`__derived AS (SELECT o.*, ${k.map((c, E) => `${we[E]} AS ${S(c.alias)}`).join(", ")} FROM ${oe})`);
  const se = (e.resultFilters || []).map(({ field: c, op: E, value: f }) => {
    if (!t.length || !["=", "!=", "<", "<=", ">", ">="].includes(E) || typeof f != "number" || !Number.isFinite(f) || Math.abs(f) > Number.MAX_SAFE_INTEGER)
      throw new d("invalid result filter");
    return `${S(c)} ${E === "!=" ? "<>" : E} ${v(f, void 0)}`;
  }), Te = se.length ? ` WHERE ${I} <> ${t.length} OR (${se.join(" AND ")})` : "";
  return `WITH ${a.join(`,
`)}
SELECT ${Q} FROM __derived${Te} ORDER BY __ord${ee}`;
}
const Me = {
  sum: "sum",
  avg: "avg",
  mean: "avg",
  min: "min",
  max: "max",
  count: "count",
  count_distinct: "count_distinct",
  distinct_count: "count_distinct",
  median: "median",
  stddev: "stddev",
  variance: "variance",
  percentile: "percentile",
  weighted_avg: "weighted_avg",
  wavg: "weighted_avg",
  weighted_mean: "weighted_avg",
  first: "first",
  last: "last",
  // REQ-AGG-008: need an order field
  array_agg: "array_agg"
  // REQ-AGG-009: ordered by its order field when given, else by value
}, Be = {
  rank: "rank",
  dense_rank: "dense_rank",
  cumulative: "cumulative",
  running_avg: "moving_avg",
  moving_avg: "moving_avg",
  percent_of_total: "percent_of_total",
  percent_of_grand_total: "percent_of_total",
  percent_of_parent: "percent_of_parent"
}, xe = {
  eq: "=",
  equals: "=",
  "=": "=",
  ne: "!=",
  not_eq: "!=",
  not_equals: "!=",
  "!=": "!=",
  gt: ">",
  ">": ">",
  gte: ">=",
  ">=": ">=",
  lt: "<",
  "<": "<",
  lte: "<=",
  "<=": "<=",
  in: "in",
  set: "in",
  not_in: "not_in",
  notin: "not_in",
  between: "between",
  contains: "contains",
  not_contains: "not_contains",
  notcontains: "not_contains",
  starts_with: "starts_with",
  startswith: "starts_with",
  ends_with: "ends_with",
  endswith: "ends_with",
  is_null: "is_null",
  isnull: "is_null",
  is_not_null: "is_not_null",
  isnotnull: "is_not_null"
}, je = "__null__";
function We(e) {
  if (!Number.isFinite(e)) throw new d("non-finite float in a path");
  if (e === 0) return Object.is(e, -0) ? "-0.0" : "0.0";
  const [n, i] = e.toExponential().split("e"), o = Number(i), t = n.startsWith("-"), s = n.replace("-", "").replace(".", "");
  let a;
  if (o >= -4 && o < 16)
    if (o >= 0) {
      const l = s.slice(0, o + 1).padEnd(o + 1, "0"), $ = s.slice(o + 1);
      a = `${l}.${$ || "0"}`;
    } else
      a = `0.${"0".repeat(-o - 1)}${s}`;
  else {
    const l = s.length > 1 ? `${s[0]}.${s.slice(1)}` : s, $ = Math.abs(o) < 10 ? `0${Math.abs(o)}` : String(Math.abs(o));
    a = `${l}e${o < 0 ? "-" : "+"}${$}`;
  }
  return t ? `-${a}` : a;
}
function Ge(e, n) {
  let i, o;
  if (e == null)
    i = "none", o = null;
  else if (typeof e == "boolean")
    i = "bool", o = e;
  else if (typeof e == "bigint")
    i = "int", o = e.toString();
  else if (typeof e == "number")
    n === "integer" ? (i = "int", o = String(Math.trunc(e))) : (i = "float", o = We(e));
  else if (typeof e == "string")
    i = "str", o = e;
  else
    throw new d(`path value of type ${typeof e}`);
  return `{"type":${JSON.stringify(i)},"value":${JSON.stringify(o)},"version":1}`;
}
function ke(e, n) {
  return `[${e.map((i, o) => JSON.stringify(Ge(i, n[o]))).join(",")}]`;
}
function Y(e, n, i) {
  if (e == null || e === je) return null;
  if (n.family === "integer" || n.family === "floating" || n.family === "decimal") {
    if (typeof e == "number") return e;
    const o = typeof e == "string" && e.trim() !== "" ? Number(e) : NaN;
    if (!Number.isFinite(o)) throw new d(`${i}: non-numeric value for a numeric column`);
    if (n.family === "integer" && !Number.isInteger(o)) throw new d(`${i}: fractional value for an integer column`);
    return o;
  }
  if (n.family === "string") {
    if (typeof e != "string") throw new d(`${i}: non-text value for a text column`);
    return e;
  }
  if (n.family === "boolean" && typeof e == "boolean") return e;
  throw new d(`${i}: ${n.family} column`);
}
function Pe(e, n, i) {
  const o = String(n.type || "").trim().toLowerCase(), t = n.caseSensitive !== !1;
  if (o === "empty" || o === "blank" || o === "not_empty" || o === "not_blank") {
    if (i.family !== "string") throw new d(`${o} on a ${i.family} column`);
    const l = { op: "or", conditions: [{ field: e, op: "is_null" }, { field: e, op: "=", value: "" }] };
    return o.startsWith("not") ? { op: "and", conditions: [{ field: e, op: "is_not_null" }, { field: e, op: "!=", value: "" }] } : l;
  }
  const s = xe[o];
  if (!s) throw new d(`filter clause ${o}`);
  if (s === "is_null" || s === "is_not_null") return { field: e, op: s };
  if (s === "in" || s === "not_in") {
    const l = (Array.isArray(n.values) ? n.values : Array.isArray(n.value) ? n.value : [n.value]).map(($) => Y($, i, `filter ${e}`));
    return { field: e, op: s, value: l };
  }
  if (s === "between") {
    const l = Array.isArray(n.values) ? n.values : Array.isArray(n.value) ? n.value : [];
    if (l.length !== 2) throw new d("between needs two values");
    return { field: e, op: s, value: l.map(($) => Y($, i, `filter ${e}`)) };
  }
  if (s === "contains" || s === "not_contains" || s === "starts_with" || s === "ends_with") {
    if (i.family !== "string" || typeof n.value != "string") throw new d(`${s} on a non-text value`);
    return { field: e, op: s, value: n.value, caseSensitive: t };
  }
  const a = Y(n.value, i, `filter ${e}`);
  if (a === null) throw new d(`comparison ${s} with NULL on ${e}`);
  return { field: e, op: s, value: a, ...i.family === "string" ? { caseSensitive: t } : {} };
}
function Ye(e, n) {
  const i = n[e.field];
  if (!i) throw new d(`filter on unknown column ${e.field}`);
  const o = e.clauses.map((t) => Pe(e.field, t, i));
  if (o.length === 0) throw new d("empty filter");
  return o.length === 1 ? o[0] : { op: e.operator === "OR" ? "or" : "and", conditions: o };
}
function Ee(e, n, i) {
  const o = Me[String(e.agg || "").toLowerCase()];
  if (!o) throw new d(`aggregation ${e.agg}`);
  if (!i[e.field]) throw new d(`measure on unknown column ${e.field}`);
  const t = { alias: n, agg: o, field: e.field };
  if (o === "weighted_avg") {
    if (!e.weightField || !i[e.weightField]) throw new d("weighted_avg without a known weight");
    t.weight = e.weightField;
  }
  if (o === "first" || o === "last") {
    if (!e.orderBy || !i[e.orderBy]) throw new d(`${o} without a known order field`);
    t.orderBy = e.orderBy;
  }
  if (o === "array_agg" && e.orderBy) {
    if (!i[e.orderBy]) throw new d("array_agg over an unknown order field");
    t.orderBy = e.orderBy;
  }
  if (o === "percentile") {
    const s = e.percentile === void 0 ? 0.5 : Number(e.percentile);
    if (!(s >= 0 && s <= 1)) throw new d("percentile outside [0, 1]");
    t.q = s;
  }
  return t;
}
function Ve(e, n, i) {
  return e.map((o, t) => {
    const s = i[n[t]];
    if (o === "null") throw new d('ambiguous "null" label in an expanded path (send rowKey)');
    return Y(o, s, "expanded path");
  });
}
function Ke(e, n) {
  if (e.kind !== "data") throw new d(`request kind ${e.kind}`);
  if (e.viewMode !== "pivot") throw new d(`view mode ${e.viewMode}`);
  if (e.layoutMode === "tabular") throw new d("tabular layout");
  if (e.showSubtotalFooters) throw new d("subtotal footers");
  if (e.groupAllowUnbalanced) throw new d("unbalanced grouping");
  if (e.customDimensions.length) throw new d("custom dimensions");
  if (e.measureAxis.placement === "rows") throw new d("measures on rows");
  const i = e.sortOptions || {};
  if (i.nulls && i.nulls !== "last" || i.columnSortBy || Object.values(i.fieldOptions || {}).some((r) => r && (r.sortType || r.sortKeyField || r.absoluteSort)) || Object.values(i.columnOptions || {}).some((r) => r && (r.sortType || r.sortKeyField || r.absoluteSort)))
    throw new d("sort options");
  e.rowFields.forEach((r) => {
    if (!n[r]) throw new d(`row field ${r}`);
  }), e.colFields.forEach((r) => {
    if (!n[r]) throw new d(`column field ${r}`);
  });
  const o = [], t = [];
  for (const r of e.valConfigs) {
    if (r.agg === "formula" || r.formula) throw new d("formula measures");
    const m = r.id || `${r.field}_${r.agg}`, _ = r.windowFn ? Be[String(r.windowFn).toLowerCase()] : void 0;
    if (r.windowFn && !_) throw new d(`window function ${r.windowFn}`);
    if (_) {
      if (e.colFields.length) throw new d("window measures with column pivot");
      o.push(Ee(r, `__base_${m}`, n)), t.push({ alias: m, func: _, of: `__base_${m}` });
    } else
      o.push(Ee(r, m, n));
  }
  if (!o.length) throw new d("no measures");
  const s = new Set(o.map((r) => r.alias)), a = [];
  for (const r of e.sorting) {
    if (r.sortType || r.sortKeyField) throw new d("sort type");
    if (e.rowFields.includes(r.id) || s.has(r.id)) {
      if (s.has(r.id) && e.colFields.length) throw new d("measure sort with column pivot");
      a.push({ field: r.id, desc: !!r.desc, ...r.absoluteSort ? { absolute: !0 } : {} });
    } else
      throw new d(`sort by ${r.id}`);
  }
  if (e.expandedAmbiguous) throw new d("expanded path with an empty or NULL member (send rowKey)");
  let l;
  if (e.expandedAll) {
    if (e.collapsedPaths.length) throw new d("collapsed paths under expand-all");
    l = null;
  } else
    l = e.expandedPaths.filter((r) => r.length > 0 && r.length < e.rowFields.length).map((r) => Ve(r, e.rowFields, n));
  return { query: {
    dataset: e.table,
    rows: [...e.rowFields],
    measures: o,
    filters: e.filters.map((r) => Ye(r, n)),
    sort: a,
    totals: "visible",
    expanded: l,
    columns: [...e.colFields],
    columnMembers: [],
    derived: t
  }, families: e.rowFields.map((r) => n[r].family) };
}
function Je(e) {
  return e.map((n) => n == null ? "null" : String(n)).join("_");
}
function x(e) {
  if (typeof e == "bigint") {
    const n = Number(e);
    if (!Number.isSafeInteger(n)) throw new d("integer result beyond 2^53", !1);
    return n;
  }
  return e;
}
function qe(e) {
  return e.map((n) => n == null ? "" : String(n)).join("|||");
}
function Xe(e, n, i) {
  const { query: o, families: t } = n, s = o.rows, a = o.columnMembers || [], l = a.map(Je);
  if (new Set(l).size !== l.length) throw new d("ambiguous pivot column labels");
  const $ = e.valConfigs.map((h) => h.id || `${h.field}_${h.agg}`), r = e.expandedAll ? null : new Set(e.expandedPaths.map((h) => h.join("|||"))), m = [];
  let _ = null;
  for (const h of i) {
    const p = Number(x(h[I])), u = s.slice(0, p).map((y) => x(h[y])), N = {};
    if (a.length ? (a.forEach((y, F) => o.measures.forEach((b) => {
      N[`${l[F]}_${b.alias}`] = x(h[K(F, b.alias)]);
    })), o.measures.forEach((y) => {
      N[`__RowTotal__${y.alias}`] = x(h[y.alias]);
    })) : $.forEach((y) => {
      N[y] = x(h[y]);
    }), p === 0) {
      s.length === 0 && m.push({ ...N, _id: "All", _path: "All", _rowKey: "[]", depth: 0, _has_children: !1, _is_expanded: !1 }), _ = {
        ...N,
        _id: "Grand Total",
        _path: "__grand_total__",
        _rowKey: "[]",
        depth: 0,
        _isTotal: !0,
        __isGrandTotal__: !0,
        _has_children: !1,
        _is_expanded: !1,
        ...s.length ? { [s[0]]: "Grand Total" } : {}
      };
      continue;
    }
    const O = qe(u), C = p < s.length, w = u[p - 1], j = {
      ...N,
      _id: w == null ? "null" : String(w),
      _path: O,
      _rowKey: ke(u, t),
      depth: p - 1,
      _has_children: C,
      _is_expanded: C && (r === null || r.has(u.map((y) => String(y)).join("|||")))
    };
    s.slice(0, p).forEach((y, F) => {
      j[y] = u[F];
    }), m.push(j);
  }
  return e.includeGrandTotal || e.showGrandTotal || (_ = null), { rows: m, grandTotalRow: _, colCombinations: l };
}
function z(e) {
  const n = e;
  if (!n || typeof n.toArray != "function") throw new d("connection returned no Arrow table");
  return n.toArray().map((i) => {
    const o = i;
    return typeof o.toJSON == "function" ? o.toJSON() : i;
  });
}
const ze = [
  [/^(VARCHAR|TEXT|STRING|CHAR|BPCHAR)/, "string"],
  [/^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|INT)/, "integer"],
  [/^(FLOAT|DOUBLE|REAL)/, "floating"],
  [/^DECIMAL/, "decimal"],
  [/^BOOL/, "boolean"],
  [/^DATE$/, "date"],
  [/^TIMESTAMP/, "timestamp"]
];
function Qe(e) {
  const n = e.toUpperCase(), i = ze.find(([o]) => o.test(n));
  return i ? i[1] : "other";
}
async function Ze(e, n) {
  const i = z(await e.query(`DESCRIBE ${'"' + n.replace(/"/g, '""') + '"'}`)), o = {};
  for (const t of i) {
    const s = String(t.column_type);
    o[String(t.column_name)] = { sqlType: s, family: Qe(s) };
  }
  return o;
}
async function et(e, n, i) {
  const o = await Ze(n, i), t = Ke(e, o), s = { table: i, columns: o };
  if (t.query.columns && t.query.columns.length) {
    const l = z(await n.query(He(t.query, s)));
    t.query.columnMembers = l.map(($) => (t.query.columns || []).map((r) => x($[r])));
  }
  const a = Fe(t.query, s);
  return { ...Xe(e, t, z(await n.query(a))), sql: a };
}
export {
  d as EmitterUnsupported,
  ke as canonicalPath,
  Ge as canonicalScalar,
  Ze as describeColumns,
  Qe as familyOf,
  Ke as planToQuery,
  We as pythonFloatRepr,
  et as runClientCore,
  Xe as shapeRows
};
