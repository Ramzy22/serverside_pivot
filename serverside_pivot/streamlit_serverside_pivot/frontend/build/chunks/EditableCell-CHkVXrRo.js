import { ax as je, ay as Ie, az as De, aA as D, aB as ue, j as u, T as Ce, aC as se, aD as Te, aE as Be, aF as ke } from "./index-BjbIxkQL.js";
import { a as r } from "./charts-DthW1Q8W.js";
const Fe = ({
  getValue: ce,
  row: m,
  column: a,
  columnConfig: o,
  displayValue: z,
  format: oe,
  numberGroupSeparator: de,
  validationRules: U,
  onCellEdit: W,
  onEditBlocked: X,
  setProps: Z,
  handleContextMenu: fe,
  editingDisabled: pe = !1,
  editingDisabledReason: E = null,
  rowEditMode: w = "cell",
  editorConfig: V = null,
  rowEditSession: l = null,
  onRequestRowStart: q,
  onRowDraftChange: O,
  onRequestRowSave: P,
  onRequestRowCancel: ee,
  requestEditorOptions: C,
  editorOptions: H = [],
  editorOptionsLoading: $ = !1,
  editorOptionsError: p = null
}) => {
  const L = ce(), d = m && m.original && m.original._path || m.id, y = je(), c = y && typeof y.resolveCurrentCellValue == "function" ? y.resolveCurrentCellValue(d, a.id, L) : L, te = y && typeof y.resolveCellDisplayValue == "function" ? y.resolveCellDisplayValue(d, a.id, z !== void 0 ? z : L) : void 0, Y = te !== void 0 ? te : z !== void 0 ? z : L, s = !!(l && l.active), G = !!(y && y.editValueDisplayMode === "original" && !s), T = Ie(
    Array.isArray(H) && H.length > 0 ? H : V && Array.isArray(V.options) ? V.options : []
  ), xe = w === "row" || w === "hybrid", t = {
    ...V && typeof V == "object" ? V : {},
    options: T
  }, i = De(t.editor, c), B = pe || !t || t.editable === !1, k = l && l.drafts && Object.prototype.hasOwnProperty.call(l.drafts, a.id) ? l.drafts[a.id] : void 0, N = l && l.errors ? l.errors[a.id] : null, le = l && l.focusColumnId ? String(l.focusColumnId) : null, J = !!(s && l && l.status !== "saving" && (!l.autoSave || !le || le === a.id || k !== void 0 || N)), [A, _] = r.useState(null), j = r.useRef(null), ae = r.useRef(`pivot-editor-${Math.random().toString(36).slice(2, 10)}`), f = !s && A !== null && !G ? A : k !== void 0 ? k : Y, [v, x] = r.useState(D(f, t)), [h, g] = r.useState(!!J), [Q, K] = r.useState(N || null), R = r.useRef(null), ne = r.useRef(D(f, t)), re = r.useRef(0), he = Array.isArray(t.validationRules) && t.validationRules.length > 0 ? t.validationRules : U && U[a.id] ? U[a.id] : [];
  r.useEffect(() => {
    const e = D(f, t), n = ne.current, b = String(e) !== String(n);
    (!h || b) && x(e), ne.current = e;
  }, [f, h, t]), r.useEffect(() => {
    h && R.current && (R.current.focus(), typeof R.current.select == "function" && i !== "checkbox" && i !== "select" && R.current.select());
  }, [i, h]), r.useEffect(() => {
    !B || !h || (g(!1), x(D(f, t)));
  }, [f, B, h, t]), r.useEffect(() => {
    if (A !== null) {
      if (G) {
        _(null);
        return;
      }
      String(Y) === String(A) && _(null);
    }
  }, [G, Y, A]), r.useEffect(() => {
    if (!s) {
      g(!1);
      return;
    }
    g(J);
  }, [s, J]), r.useEffect(() => {
    K(N || null);
  }, [N]), r.useEffect(() => {
    !h || !C || t.optionsSource && C(t, a.id, o || null);
  }, [a.id, o, h, C, t]), r.useEffect(() => () => {
    j.current && clearTimeout(j.current);
  }, []);
  const ye = (e) => Be(e, he, {
    columnId: a.id,
    columnLabel: a.id,
    rowValues: s ? {
      ...l && l.originalValues || {},
      ...l && l.drafts || {},
      [a.id]: e
    } : null
  }), ve = () => Te(
    f,
    t,
    /** @param {any} [nextValue] @returns {any} */
    (e) => ke(e, oe, void 0, de)
  ), ge = (e) => {
    const n = {
      rowId: d,
      colId: a.id,
      value: e,
      oldValue: c,
      rowPath: d || null,
      source: "inline-edit",
      timestamp: Date.now()
    };
    if (o && typeof o == "object" && o.field && (n.aggregation = {
      field: o.field,
      agg: o.agg,
      weightField: o.weightField || null,
      windowFn: o.windowFn || null
    }), typeof W == "function") {
      W(n);
      return;
    }
    Z && Z({ cellUpdate: n });
  }, M = (e) => (typeof O != "function" || O(d, a.id, e, {
    columnConfig: o || null,
    editorConfig: t,
    currentValue: c
  }), !0), F = ({ keepEditing: e = !1, nextValue: n = v } = {}) => {
    const b = se(n, t, c), ie = ye(b);
    return ie.valid ? (K(null), s ? (M(b), l && l.autoSave && typeof P == "function" ? (g(!1), P(d), !0) : (e || g(!1), !0)) : (String(b) !== String(c) && (_(b), j.current && clearTimeout(j.current), j.current = setTimeout(() => {
      j.current = null, _(null);
    }, 2e3), ge(b)), e || g(!1), !0)) : (K(ie.error || "Invalid value"), s && M(b), !1);
  }, be = () => {
    if (B) {
      const n = Date.now();
      E && typeof X == "function" && n - re.current > 400 && (re.current = n, X({
        rowId: d,
        colId: a.id,
        reason: E
      }));
      return;
    }
    if (!s && xe && typeof q == "function") {
      q(m, {
        trigger: "cell",
        focusColumnId: a.id,
        autoSave: !0
      });
      return;
    }
    x(D(k !== void 0 ? k : c ?? "", t)), g(!0), typeof C == "function" && t.optionsSource && C(t, a.id, o || null);
  }, me = () => {
    F();
  }, S = {
    width: "100%",
    height: "100%",
    border: Q ? "2px solid #dc2626" : "2px solid #2196f3",
    borderRadius: "0",
    padding: i === "checkbox" ? "0 6px" : "0 4px",
    margin: 0,
    outline: "none",
    fontFamily: "inherit",
    fontSize: "inherit",
    textAlign: i === "number" ? "right" : "left",
    background: "transparent",
    ...ue
  }, I = {
    ref: R,
    "data-edit-rowid": d,
    "data-edit-colid": a.id,
    "data-editor-type": i,
    onBlur: me,
    /** @param {any} [e] @returns {any} */
    onKeyDown: (e) => {
      if (e.key === "Enter" && i !== "textarea") {
        if (e.preventDefault(), s) {
          F() && l && !l.autoSave && (e.ctrlKey || e.metaKey) && typeof P == "function" && P(d);
          return;
        }
        F();
      }
      if (e.key === "Escape") {
        if (e.preventDefault(), s && typeof ee == "function") {
          ee(d);
          return;
        }
        g(!1), K(null), x(D(c ?? "", t));
      }
    },
    style: S
  }, Ve = () => i === "textarea" ? /* @__PURE__ */ u.jsx(
    "textarea",
    {
      ...I,
      rows: t.rows || 3,
      value: v,
      onChange: (e) => x(e.target.value),
      placeholder: t.placeholder || "",
      style: {
        ...S,
        resize: "none",
        paddingTop: "6px",
        paddingBottom: "6px",
        minHeight: "100%"
      }
    }
  ) : i === "checkbox" ? /* @__PURE__ */ u.jsx(
    "label",
    {
      style: {
        ...S,
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        cursor: B ? "default" : "pointer"
      },
      children: /* @__PURE__ */ u.jsx(
        "input",
        {
          ...I,
          type: "checkbox",
          checked: !!v,
          onChange: (e) => {
            const n = !!e.target.checked;
            if (x(n), s) {
              M(n);
              return;
            }
            F({ nextValue: n });
          },
          style: { width: "16px", height: "16px" }
        }
      )
    }
  ) : i === "select" ? /* @__PURE__ */ u.jsxs(
    Ce,
    {
      ...I,
      size: "sm",
      value: v ?? "",
      onChange: (e) => {
        const n = e.target.value;
        if (x(n), s) {
          M(se(n, t, c));
          return;
        }
        t.saveOnChange !== !1 && F({ nextValue: n });
      },
      disabled: $ || !!p,
      title: p || void 0,
      style: {
        ...S,
        ...p ? { border: "2px solid #dc2626" } : {}
      },
      children: [
        $ && /* @__PURE__ */ u.jsx("option", { value: "", children: "Loading…" }),
        p && /* @__PURE__ */ u.jsx("option", { value: "", children: "Error loading options" }),
        !$ && !p && !t.allowCustomValue && /* @__PURE__ */ u.jsx("option", { value: "", children: "Select…" }),
        !p && T.map(
          /** @param {any} [option] @returns {any} */
          (e) => /* @__PURE__ */ u.jsx("option", { value: e.value, children: e.label }, `${String(e.value)}:${e.label}`)
        )
      ]
    }
  ) : i === "richSelect" ? /* @__PURE__ */ u.jsxs(u.Fragment, { children: [
    /* @__PURE__ */ u.jsx(
      "input",
      {
        ...I,
        type: "text",
        value: v,
        list: !p && T.length > 0 ? ae.current : void 0,
        onChange: (e) => x(e.target.value),
        placeholder: $ ? "Loading…" : p ? "Error loading options" : t.placeholder || "",
        title: p || I.title,
        style: {
          ...S,
          ...p ? { border: "2px solid #dc2626" } : {}
        }
      }
    ),
    T.length > 0 && /* @__PURE__ */ u.jsx("datalist", { id: ae.current, children: T.map(
      /** @param {any} [option] @returns {any} */
      (e) => /* @__PURE__ */ u.jsx("option", { value: String(e.value), children: e.label }, `${String(e.value)}:${e.label}`)
    ) })
  ] }) : /* @__PURE__ */ u.jsx(
    "input",
    {
      ...I,
      type: i === "date" ? "date" : i === "number" ? "number" : "text",
      value: v,
      min: t.min,
      max: t.max,
      step: t.step,
      onChange: (e) => x(e.target.value),
      placeholder: t.placeholder || ""
    }
  );
  return h ? Ve() : /* @__PURE__ */ u.jsx(
    "div",
    {
      onDoubleClick: (e) => {
        e.stopPropagation(), be();
      },
      onContextMenu: (e) => fe(e, f, a.id, m),
      "data-display-rowid": d,
      "data-display-colid": a.id,
      "data-display-value": f != null ? String(f) : "",
      style: {
        width: "100%",
        height: "100%",
        display: "flex",
        alignItems: "center",
        justifyContent: i === "number" ? "flex-end" : "flex-start",
        paddingRight: i === "number" ? "8px" : "0",
        paddingLeft: i === "number" ? "0" : "8px",
        cursor: B ? "default" : "cell",
        border: Q ? "1px solid red" : "1px solid transparent",
        ...ue
      },
      title: Q || E || void 0,
      children: ve()
    }
  );
};
export {
  Fe as default
};
