import { C as X, f as Y } from "./index-BjbIxkQL.js";
function ee(c, n) {
  return {
    format: c.format,
    filename: c.filename,
    contentType: c.mimeType,
    data: n,
    rows: c.rowCount,
    columns: c.colCount
  };
}
class U {
  static buildDataPlan(n, f = 0) {
    const a = n.rawRequest.payload, o = !!((a == null ? void 0 : a.all_rows) ?? (a == null ? void 0 : a.allRows));
    return {
      ...n,
      ...o ? { expandedAll: !0, expandedAmbiguous: !1, collapsedPaths: [] } : {},
      colStart: null,
      colEnd: null,
      start: 0,
      end: Math.max(1e7, f + 1e4)
    };
  }
  static prepare(n, f, a) {
    const o = n.rawRequest.payload && typeof n.rawRequest.payload == "object" ? n.rawRequest.payload : {}, I = typeof o.format == "string" ? o.format.trim().toLowerCase() : "csv", d = I === "xls" ? "xlsx" : I, h = o.styleOptions && typeof o.styleOptions == "object" ? o.styleOptions : o.style_options && typeof o.style_options == "object" ? o.style_options : {}, w = o.includeHeaders !== void 0 ? !!o.includeHeaders : o.include_headers !== void 0 ? !!o.include_headers : h.includeHeaders !== void 0 ? !!h.includeHeaders : !0, L = typeof o.partId == "string" && o.partId ? o.partId : null, $ = typeof o.partLabel == "string" && o.partLabel.trim() ? o.partLabel.trim() : null, z = U.buildDataPlan(n, (a == null ? void 0 : a.rows.length) ?? f.filteredRows.length), v = X.buildDataResponse(z, f, a);
    let C = Array.isArray(v.data) ? v.data : [];
    if (L && Number.isFinite(Number(o.rowStart)) && Number.isFinite(Number(o.rowEnd))) {
      const e = Math.max(0, Math.floor(Number(o.rowStart))), t = Math.max(e, Math.floor(Number(o.rowEnd)));
      C = C.slice(e, t);
    }
    const E = Array.isArray(v.columns) ? v.columns : [], M = Array.isArray(o.colIds) ? o.colIds : Array.isArray(o.col_ids) ? o.col_ids : null, p = h.headerLabels && typeof h.headerLabels == "object" ? h.headerLabels : {}, k = n.layoutMode === "tabular" || n.viewMode === "table", u = [], P = /* @__PURE__ */ Object.create(null), x = (e, t, s, r) => {
      if (!e || P[e]) return;
      P[e] = !0;
      const l = (typeof p[t] == "string" && p[t] ? String(p[t]) : typeof p[e] == "string" && p[e] ? String(p[e]) : "") || (s ? n.rowFields.join(" / ") || "Hierarchy" : r ? Y(t) : t);
      u.push({ key: e, colId: t, header: l, isHierarchy: s });
    };
    if (M && M.length > 0) {
      for (const e of M)
        if (!(typeof e != "string" || !e || e === "__row_number__" || e === "__colPending"))
          if (e === "hierarchy")
            if (n.layoutMode === "tabular" && n.viewMode !== "table")
              for (const t of n.rowFields)
                x(t, t, !1, !0);
            else
              x("_id", "hierarchy", !0, !0);
          else
            x(e, e, !1, !0);
    } else if (L && n.colStart !== null && n.colEnd !== null) {
      const e = E.slice(n.colStart, n.colEnd + 1);
      for (const t of e)
        x(t, t, t === "_id", !1);
    } else
      for (const e of E)
        x(e, e, e === "_id", !1);
    const _ = u.map((e) => e.header), y = C.map(
      (e) => u.map((t) => {
        if (t.isHierarchy) {
          const r = e._label !== void 0 && e._label !== null ? e._label : e._id !== void 0 && e._id !== null ? e._id : "", i = Number.isFinite(Number(e.depth)) ? Math.max(0, Math.floor(Number(e.depth))) : 0;
          return `${d !== "json" && !k && i > 0 ? "  ".repeat(i) : ""}${String(r)}`;
        }
        const s = e[t.key];
        return s === void 0 ? null : s;
      })
    ), O = d === "xlsx" ? "xlsx" : d === "tsv" ? "tsv" : d === "json" ? "json" : d === "html" ? "html" : "csv", J = d === "xlsx" ? "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" : d === "json" ? "application/json;charset=utf-8;" : d === "html" ? "text/html;charset=utf-8;" : d === "tsv" ? "text/tab-separated-values;charset=utf-8;" : "text/csv;charset=utf-8;", K = typeof o.filename == "string" && o.filename.trim() ? o.filename.trim() : $ ? `pivot_export_${$}.${O}` : `pivot_export.${O}`, j = _.map((e) => Math.max(String(e || "").length, 8));
    for (const e of y)
      for (let t = 0; t < u.length; t += 1) {
        const s = e[t] === null || e[t] === void 0 ? 0 : String(e[t]).length;
        s > j[t] && (j[t] = s);
      }
    let T = w ? [_] : [], F = [];
    const S = h.mergedHeaderRows;
    if (w && d === "xlsx" && Array.isArray(S) && S.length > 0 && u.length > 0) {
      const e = /* @__PURE__ */ Object.create(null);
      for (let l = 0; l < u.length; l += 1)
        e[u[l].colId] = l, e[u[l].key] === void 0 && (e[u[l].key] = l);
      const t = S.length, s = [];
      for (let l = 0; l < t; l += 1)
        s.push(u.map(() => ""));
      const r = [];
      let i = !1;
      for (let l = 0; l < t; l += 1) {
        const V = Array.isArray(S[l]) ? S[l] : [];
        for (const H of V) {
          if (!H || typeof H != "object") continue;
          const m = H, W = Array.isArray(m.columnIds) ? m.columnIds : [], b = [];
          for (const A of W)
            typeof A == "string" && e[A] !== void 0 && b.push(e[A]);
          if (b.length === 0) continue;
          b.sort((A, Q) => A - Q);
          const g = b[0], N = b[b.length - 1], G = Number.isFinite(Number(m.rowSpan)) ? Math.max(1, Math.floor(Number(m.rowSpan))) : 1, q = Math.min(t - 1, l + G - 1), B = m.label === null || m.label === void 0 ? "" : String(m.label);
          s[l][g] = B, B.length > j[g] && g === N && (j[g] = B.length), (N > g || q > l) && r.push({ s: { r: l, c: g }, e: { r: q, c: N } }), i = !0;
        }
      }
      i && (T = s, F = r);
    }
    let R = "";
    if (d === "json") {
      const e = C.map((t, s) => {
        const r = {};
        for (let i = 0; i < u.length; i += 1)
          r[u[i].header || u[i].colId] = y[s][i];
        return r;
      });
      R = JSON.stringify(e, null, 2);
    } else if (d === "html") {
      const e = w ? `<thead><tr>${_.map((s) => `<th>${D(String(s ?? ""))}</th>`).join("")}</tr></thead>` : "", t = y.map((s) => `<tr>${s.map((r) => `<td>${D(r == null ? "" : String(r))}</td>`).join("")}</tr>`).join(`
`);
      R = `<table>${e}<tbody>${t}</tbody></table>`;
    } else if (d !== "xlsx") {
      const e = d === "tsv" ? "	" : ",", t = (r) => {
        if (r == null) return "";
        const i = Array.isArray(r) ? r.join(", ") : String(r);
        return i.includes(e) || i.includes('"') || i.includes(`
`) || i.includes("\r") ? `"${i.replace(/"/g, '""')}"` : i;
      }, s = [];
      w && s.push(_.map((r) => t(r)).join(e));
      for (const r of y)
        s.push(r.map((i) => t(i)).join(e));
      R = s.join(`
`);
    }
    return {
      format: d,
      filename: K,
      mimeType: J,
      content: R,
      includeHeaders: w,
      exportColumns: u,
      headers: _,
      headerRows: T,
      rows: y,
      merges: F,
      colWidths: j,
      rowCount: y.length,
      colCount: u.length
    };
  }
}
function te(c) {
  if (typeof Buffer < "u")
    return new Uint8Array(Buffer.from(c, "utf-8"));
  if (typeof TextEncoder < "u")
    return new TextEncoder().encode(c);
  const n = unescape(encodeURIComponent(c)), f = new Uint8Array(n.length);
  for (let a = 0; a < n.length; a += 1)
    f[a] = n.charCodeAt(a);
  return f;
}
function oe(c) {
  try {
    if (typeof Buffer < "u")
      return Buffer.from(c).toString("base64");
    if (typeof btoa == "function") {
      const n = [];
      for (let a = 0; a < c.length; a += 32768)
        n.push(String.fromCharCode(...Array.from(c.subarray(a, a + 32768))));
      return btoa(n.join(""));
    }
  } catch {
  }
  return "";
}
function D(c) {
  return c.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}
export {
  U as ClientExportBuilder,
  ee as buildPreparedExportPayload,
  oe as encodeBytesBase64,
  te as encodeBytesToUtf8
};
