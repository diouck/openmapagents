import { useState } from "react";

// Fenêtre d'attributs d'un objet (clic droit) : consultation et édition.
// hit = { layerId, layerName, srcIdx, feature }. srcIdx null → objet non modifiable
// (couche tuilée / serveur), seule la consultation est proposée.

const HIDDEN = ["_i", "_g", "_idx", "geom_json", "geom_wkt"];

const btn = { border: "1px solid #ccc", background: "#f5f5f5", borderRadius: 4, cursor: "pointer", fontSize: 11, padding: "3px 6px" };
const cell = { padding: "3px 6px", verticalAlign: "top" };
const input = { width: "100%", boxSizing: "border-box", fontSize: 11, padding: "2px 4px", border: "1px solid #ccc", borderRadius: 3, fontFamily: "inherit" };

const show = (v) => (v == null || v === "" ? null : typeof v === "object" ? JSON.stringify(v) : String(v));

// Reconvertit la saisie dans le type d'origine quand c'est possible
function parseValue(text, original) {
  const t = text.trim();
  if (t === "") return null;
  if (typeof original === "number" || (original == null && /^-?\d+(\.\d+)?$/.test(t))) {
    const n = Number(t.replace(",", "."));
    if (Number.isFinite(n)) return n;
  }
  if (typeof original === "boolean") {
    if (/^(true|vrai|oui|1)$/i.test(t)) return true;
    if (/^(false|faux|non|0)$/i.test(t)) return false;
  }
  if (original != null && typeof original === "object") {
    try { return JSON.parse(t); } catch (_) {}
  }
  return text;
}

export default function FeatureInspector({ hit, index, total, onNav, onZoom, onSave }) {
  const props = hit.feature.properties || {};
  const entries = Object.entries(props).filter(([k]) => !HIDDEN.includes(k));
  const editable = hit.srcIdx != null;

  const [editing, setEditing] = useState(false);
  const [rows, setRows] = useState([]); // [{key, orig, text, removed}]
  const [newKey, setNewKey] = useState("");
  const [err, setErr] = useState("");
  const [saved, setSaved] = useState(false);

  const startEdit = () => {
    setRows(entries.map(([k, v]) => ({ key: k, orig: v, text: show(v) ?? "", removed: false })));
    setNewKey(""); setErr(""); setEditing(true);
  };

  const addField = () => {
    const k = newKey.trim();
    if (!k) return;
    if (rows.some(r => r.key === k && !r.removed) || HIDDEN.includes(k)) { setErr(`Le champ « ${k} » existe déjà`); return; }
    setRows(r => [...r.filter(x => x.key !== k), { key: k, orig: undefined, text: "", removed: false, isNew: true }]);
    setNewKey(""); setErr("");
  };

  const save = () => {
    const out = {};
    // Les champs internes masqués sont conservés tels quels
    Object.entries(props).forEach(([k, v]) => { if (HIDDEN.includes(k)) out[k] = v; });
    rows.forEach(r => { if (!r.removed) out[r.key] = parseValue(r.text, r.orig); });
    onSave(out);
    setEditing(false); setSaved(true); setTimeout(() => setSaved(false), 2000);
  };

  return (
    <div style={{ fontFamily: "inherit", minWidth: 240, maxWidth: 360, maxHeight: "min(60vh, 460px)", overflowY: "auto", overscrollBehavior: "contain", paddingRight: 2 }}
      onWheel={e => e.stopPropagation()}>
      <div style={{ display: "flex", alignItems: "center", gap: 6, marginBottom: 6, paddingRight: 14 }}>
        <span style={{ fontSize: 12, fontWeight: 700, color: "#222", flex: 1, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }} title={hit.layerName}>{hit.layerName}</span>
        {total > 1 && !editing && <>
          <button onClick={() => onNav(-1)} style={{ ...btn, padding: "0 5px" }}>◀</button>
          <span style={{ fontSize: 10, color: "#666" }}>{index + 1}/{total}</span>
          <button onClick={() => onNav(1)} style={{ ...btn, padding: "0 5px" }}>▶</button>
        </>}
      </div>
      <div style={{ fontSize: 10, color: "#888", marginBottom: 4 }}>
        {hit.feature.geometry?.type || ""} · {entries.length} attribut{entries.length > 1 ? "s" : ""}
        {editing && <span style={{ color: "#c77700", marginLeft: 6 }}>· édition</span>}
        {saved && <span style={{ color: "#1a8a3a", marginLeft: 6 }}>✓ enregistré</span>}
      </div>

      <div style={{ maxHeight: 260, overflowY: "auto", overscrollBehavior: "contain", border: "1px solid #eee", borderRadius: 4 }}>
        <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 11 }}><tbody>
          {!editing && (entries.length ? entries.map(([k, v], i) => (
            <tr key={k} style={{ background: i % 2 ? "#fafafa" : "#fff" }}>
              <td style={{ ...cell, color: "#777", whiteSpace: "nowrap", borderRight: "1px solid #eee" }}>{k}</td>
              <td style={{ ...cell, color: "#222", wordBreak: "break-word" }}>{show(v) ?? <i style={{ color: "#bbb" }}>vide</i>}</td>
            </tr>
          )) : <tr><td style={{ padding: 6, color: "#999" }}>Aucun attribut</td></tr>)}

          {editing && rows.map((r, i) => (
            <tr key={r.key} style={{ background: i % 2 ? "#fafafa" : "#fff", opacity: r.removed ? 0.4 : 1 }}>
              <td style={{ ...cell, color: "#777", whiteSpace: "nowrap", borderRight: "1px solid #eee", textDecoration: r.removed ? "line-through" : "none" }}>{r.key}</td>
              <td style={{ ...cell, width: "100%" }}>
                <input value={r.text} disabled={r.removed} style={input}
                  onChange={e => { const t = e.target.value; setRows(rs => rs.map(x => x.key === r.key ? { ...x, text: t } : x)); }}
                  onKeyDown={e => { if (e.key === "Enter") save(); if (e.key === "Escape") setEditing(false); }} />
              </td>
              <td style={{ ...cell, padding: "3px 4px" }}>
                <button title={r.removed ? "Restaurer" : "Supprimer le champ"} style={{ ...btn, padding: "0 5px" }}
                  onClick={() => setRows(rs => r.isNew ? rs.filter(x => x.key !== r.key) : rs.map(x => x.key === r.key ? { ...x, removed: !x.removed } : x))}>
                  {r.removed ? "↺" : "✕"}
                </button>
              </td>
            </tr>
          ))}
        </tbody></table>
      </div>

      {editing && (
        <div style={{ display: "flex", gap: 4, marginTop: 6 }}>
          <input placeholder="Nouveau champ" value={newKey} style={{ ...input, flex: 1 }}
            onChange={e => setNewKey(e.target.value)} onKeyDown={e => { if (e.key === "Enter") addField(); }} />
          <button onClick={addField} style={btn}>＋ Ajouter</button>
        </div>
      )}
      {err && <div style={{ fontSize: 10, color: "#c0392b", marginTop: 4 }}>{err}</div>}

      <div style={{ display: "flex", gap: 6, marginTop: 6 }}>
        {!editing ? <>
          <button onClick={onZoom} style={{ ...btn, flex: 1 }}>🔍 Zoomer</button>
          {editable
            ? <button onClick={startEdit} style={{ ...btn, flex: 1 }}>✏️ Modifier</button>
            : <button disabled title="Couche non modifiable (données tuilées ou serveur)" style={{ ...btn, flex: 1, opacity: 0.5, cursor: "not-allowed" }}>✏️ Modifier</button>}
          <button onClick={() => navigator.clipboard?.writeText(JSON.stringify(props, null, 2))} style={{ ...btn, flex: 1 }}>📋 Copier</button>
        </> : <>
          <button onClick={() => setEditing(false)} style={{ ...btn, flex: 1 }}>Annuler</button>
          <button onClick={save} style={{ ...btn, flex: 1, background: "#1a8a3a", color: "#fff", borderColor: "#1a8a3a" }}>💾 Enregistrer</button>
        </>}
      </div>
    </div>
  );
}
