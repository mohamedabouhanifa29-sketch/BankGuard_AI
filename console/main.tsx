import React, { useState as state, useEffect as effect, useRef } from "react";
import { createRoot } from "react-dom/client";
import {
  LayoutDashboard,
  Activity,
  ArrowLeftRight,
  Siren,
  BrainCircuit,
  Workflow,
  ChartNoAxesCombined,
  ShieldCheck,
  Radio,
  BookOpen,
  PanelLeft,
  Sun,
  Moon,
  RefreshCw,
  LogOut,
  ArrowUpRight,
  ChevronRight,
  ChevronLeft,
  Download,
  Info,
  Play,
  Square,
  Repeat2,
  X,
  Layers,
  Wallet,
  TriangleAlert,
  CheckCheck,
  Percent,
  ScanEye,
  Clock,
  Search,
  Shield,
  Database,
} from "lucide-react";
import * as ec from "echarts/core";
import { BarChart, LineChart, PieChart } from "echarts/charts";
import {
  TooltipComponent,
  GridComponent,
  LegendComponent,
} from "echarts/components";
import { CanvasRenderer } from "echarts/renderers";
import "@fontsource-variable/inter";
import "./style.css";
import { guide, nodes, paths } from "./lessons";
ec.use([
  BarChart,
  LineChart,
  PieChart,
  TooltipComponent,
  GridComponent,
  LegendComponent,
  CanvasRenderer,
]);
const titles = [
  "Vue d’ensemble",
  "Simulation bancaire",
  "Transactions",
  "Centre des alertes",
  "Intelligence artificielle",
  "Pipeline Big Data",
  "Analyse historique",
  "Qualité des données",
  "Surveillance système",
  "Comprendre le projet",
];
const icons = [
  LayoutDashboard,
  Activity,
  ArrowLeftRight,
  Siren,
  BrainCircuit,
  Workflow,
  ChartNoAxesCombined,
  ShieldCheck,
  Radio,
  BookOpen,
];
const kinds = ["TRANSFER", "CASH_OUT", "PAYMENT", "CASH_IN", "DEBIT"],
  risks = ["LOW", "MEDIUM", "HIGH", "CRITICAL"],
  reviews = [
    "Nouvelle",
    "En analyse",
    "Confirmée par un analyste",
    "Faux positif",
    "Clôturée",
  ];
const translate: any = {
  TRANSFER: "Virement",
  CASH_OUT: "Retrait",
  PAYMENT: "Paiement",
  CASH_IN: "Dépôt",
  DEBIT: "Débit",
  LOW: "Faible",
  MEDIUM: "Modéré",
  HIGH: "Élevé",
  CRITICAL: "Critique",
  live: "Direct",
  test: "Démo initiale",
  paysim: "Archive PaySim",
  stream: "Flux",
  batch: "Historique",
  validation: "Validation",
  LogisticRegression: "Régression logistique",
  RandomForestClassifier: "Forêt aléatoire",
  GBTClassifier: "Gradient boosting",
};
const label = (s: any) => translate[s] || s;
const num = (x: any, d = 0) =>
  x == null
    ? "—"
    : Number(x).toLocaleString("fr-FR", { maximumFractionDigits: d });
const pct = (v: any) => (v == null ? "—" : num(v * 100, 2) + " %");
const time = (s: any) =>
  s
    ? new Date(s).toLocaleString("fr-FR", {
        timeZone: "UTC",
        dateStyle: "short",
        timeStyle: "medium",
      })
    : "—";
const colors = ["#478aff", "#22d3ee", "#9278f9", "#16c79c", "#f8ae47"];
const defaults = {
  source: "live",
  kind: "",
  risk: "",
  start: "",
  end: "",
  run: "",
  search: "",
};
const urls: any = {
  Superset: "18088/superset/dashboard/bankguard-1/",
  Grafana: "13000/d/bankguard",
  Airflow: "18080/",
  MLflow: "15000/#/models",
};
function Tool({ name }) {
  return (
    <a
      className="btn"
      target="_blank"
      rel="noreferrer"
      href={"http://127.0.0.1:" + urls[name]}
    >
      {name}
      <ArrowUpRight />
    </a>
  );
}
function Mark() {
  return (
    <div className="brand">
      <svg viewBox="0 0 40 44" width="36">
        <path fill="#367efa" d="M20 1 38 8V21Q36 34 20 43Q4 34 2 21V8Z" />
        <path fill="#52e2ff" d="M20 6 33 11V21L20 36Z" />
        <path
          stroke="white"
          strokeWidth="3"
          fill="none"
          d="M7 21H14L18 13L22 27L26 20H33"
        />
      </svg>
      <b>
        BANKGUARD <em>AI</em>
      </b>
    </div>
  );
}
async function api(path: string, body?: any) {
  const r = await fetch(
    "/api/" + path,
    body === undefined
      ? {}
      : {
          method: "POST",
          headers: { "Content-Type": "application/json", "X-BankGuard": "1" },
          body: JSON.stringify(body),
        },
  );
  if (r.status === 401) {
    window.dispatchEvent(new Event("expired"));
    throw Error("Session expirée ou mot de passe incorrect.");
  }
  if (!r.ok)
    throw Error(
      r.status === 409
        ? "Une simulation est déjà en cours ou terminée."
        : r.status === 422
          ? "Paramètres invalides. Vérifiez les champs."
          : r.status === 503
            ? "Service indisponible ou agrégats PaySim en préparation."
            : "Données indisponibles. Vérifiez la connexion et les services.",
    );
  return r.json();
}
function useData(path: string, tick: number) {
  const [r, set] = state<any>({});
  effect(() => {
    let valid = true;
    if (path)
      api(path)
        .then((data) => {
          if (valid) set({ path, data });
        })
        .catch((e) => {
          if (valid) set({ path, error: e.message });
        });
    return () => {
      valid = false;
    };
  }, [path, tick]);
  return r.path === path ? r : {};
}
function Panel({ title, children, className = "", side = null as any }) {
  return (
    <section className={"panel " + className}>
      <div className="heading">
        <h3>{title}</h3>
        {side}
      </div>
      {children}
    </section>
  );
}
function Stat({ title, value, hint, Icon = Activity, color = "blue" }) {
  return (
    <div className={"stat " + color}>
      <div className="flex items-center gap-2">
        <i>
          <Icon />
        </i>
        {title}
        <span className="help" tabIndex={0}>
          <Info />
          <small>{hint}</small>
        </span>
      </div>
      <strong>{value}</strong>
    </div>
  );
}
function Chart({
  rows,
  keys = ["n"],
  kind = "bar",
  palette = colors,
  height = 244,
}: any) {
  const ref = useRef<HTMLDivElement>(null);
  effect(() => {
    if (!ref.current || !rows?.length) return;
    const c = ec.init(ref.current),
      pie = kind === "pie",
      names: any = {
        n: "Opérations",
        alerts: "Alertes",
        labels: "Fraudes étiquetées",
        volume: "Volume",
        suspect: "Montant suspect",
        f1: "F1",
        precision_score: "Précision",
        recall: "Rappel",
      };
    const textStyle = {
      color: getComputedStyle(document.body).getPropertyValue("--muted"),
      fontFamily: "Inter Variable",
      fontSize: 11,
    };
    const labels = rows.map((r: any) => label(r.name));
    c.setOption({
      color: palette,
      textStyle,
      animationDuration: 380,
      tooltip: {
        trigger: pie ? "item" : "axis",
        confine: true,
        valueFormatter: (v: any) => num(v, 3),
      },
      legend: {
        show: pie || keys.length > 1,
        bottom: 0,
        textStyle,
        icon: "circle",
        itemWidth: 8,
        itemHeight: 8,
      },
      grid: {
        top: 15,
        bottom: keys.length > 1 ? 50 : 26,
        left: 6,
        right: 18,
        containLabel: true,
      },
      ...(!pie
        ? {
            xAxis: {
              type: "category",
              data: labels,
              axisTick: { show: false },
              axisLine: { show: false },
              axisLabel: {
                hideOverlap: true,
                formatter: (s: string) => (s.includes("-") ? s.slice(5) : s),
                ...textStyle,
              },
            },
            yAxis: {
              type: "value",
              splitLine: { lineStyle: { color: "#8798b126", type: "dashed" } },
              axisLabel: {
                ...textStyle,
                formatter: (v: number) =>
                  Intl.NumberFormat("fr", { notation: "compact" }).format(v),
              },
            },
          }
        : {}),
      series: pie
        ? [
            {
              type: "pie",
              radius: ["48%", "69%"],
              center: ["50%", "42%"],
              label: { show: false },
              padAngle: 3,
              itemStyle: { borderRadius: 4 },
              data: rows.map((r: any, i: number) => ({
                name: labels[i],
                value: r[keys[0]],
              })),
            },
          ]
        : keys.map((k: string, i: number) => ({
            name: names[k],
            type: kind,
            data: rows.map((r: any) => r[k]),
            barMaxWidth: 36,
            smooth: 0.22,
            showSymbol: rows.length < 20,
            itemStyle: { borderRadius: [5, 5, 0, 0] },
            areaStyle:
              kind === "line"
                ? {
                    color: new ec.graphic.LinearGradient(0, 0, 0, 1, [
                      { offset: 0, color: palette[i] + "55" },
                      { offset: 1, color: palette[i] + "02" },
                    ]),
                  }
                : undefined,
          })),
    });
    const resize = new ResizeObserver(() => c.resize());
    resize.observe(ref.current);
    return () => {
      resize.disconnect();
      c.dispose();
    };
  }, [JSON.stringify([rows, keys, kind, palette]), document.body.className]);
  return rows?.length ? (
    <div ref={ref} style={{ height }} />
  ) : (
    <p>Aucune donnée dans cette sélection.</p>
  );
}
function Select({ value, on, items, all = "", name }: any) {
  return (
    <select
      aria-label={name || all}
      value={value}
      onChange={(e) => on(e.target.value)}
    >
      {all && <option value="">{all}</option>}
      {items.map((x: any) => (
        <option key={x.id ?? x} value={x.id ?? x}>
          {x.name ?? label(x)}
        </option>
      ))}
    </select>
  );
}
function Filters({ f, update, runs, history = false }: any) {
  return (
    <div className="filters">
      {!history && (
        <Select
          name="Source"
          value={f.source}
          items={["live", "test", "paysim"]}
          on={(source) => update({ ...defaults, source })}
        />
      )}
      <Select
        all="Tous les types"
        items={kinds}
        value={f.kind}
        on={(kind) => update({ kind })}
      />
      <Select
        all="Tous les risques"
        items={risks}
        value={f.risk}
        on={(risk) => update({ risk })}
      />
      {f.source === "live" && (
        <Select
          all="Toutes les sessions"
          items={(runs || []).map((r: any) => ({
            id: r.id,
            name: time(r.start),
          }))}
          value={f.run}
          on={(run) => update({ run })}
        />
      )}
      {["start", "end"].map((k, i) => (
        <label key={k}>
          {i ? "Au" : "Du"}{" "}
          <input
            type="date"
            value={f[k]}
            onChange={(e) => update({ [k]: e.target.value })}
          />
        </label>
      ))}
      <button
        title="Réinitialiser"
        onClick={() => update({ ...defaults, source: f.source })}
      >
        <RefreshCw />
      </button>
    </div>
  );
}
function Overview({ data, history, latest, open, go }: any) {
  const [unit, set] = state("hour");
  const x = data.total[0];
  if (!x) return <p>Aucune opération pour ces filtres.</p>;
  return (
    <>
      <div className="stats">
        <Stat
          title="Transactions"
          value={num(x.n)}
          Icon={Layers}
          hint="Nombre de clés métier distinctes publiées dans Gold. Les relectures ne gonflent pas ce total."
        />
        <Stat
          title="Volume financier"
          value={num(x.volume, 2)}
          Icon={Wallet}
          color="cyan"
          hint="Somme des montants de la sélection. Mesure les fonds en jeu, en unités du simulateur."
        />
        <Stat
          title="Alertes"
          value={num(x.alerts)}
          Icon={Siren}
          color="red"
          hint="Somme des décisions positives du modèle. Ce sont les dossiers à examiner."
        />
        <Stat
          title="Taux suspect"
          value={pct(x.alerts / x.n)}
          Icon={Percent}
          color="orange"
          hint="Alertes divisées par le nombre d’opérations. Indique la charge de revue."
        />
      </div>
      <div className="duo">
        <Panel
          title={history ? "Activité simulée" : "Activité bancaire"}
          side={
            <Select
              name="Granularité"
              items={[
                { id: "hour", name: "Par heure" },
                { id: "day", name: "Par jour" },
              ]}
              value={unit}
              on={set}
            />
          }
        >
          <Chart
            rows={data[unit]}
            kind="line"
            keys={history ? ["n", "alerts", "labels"] : ["n", "alerts"]}
            palette={["#478aff", "#fa697b", "#22d3ee"]}
          />
        </Panel>
        <Panel title="Types de transactions">
          <Chart rows={data.type} kind="pie" />
        </Panel>
      </div>
      <div className="trip">
        <Panel title="Décisions du modèle">
          <Chart
            height={176}
            kind="pie"
            palette={["#12c59b", "#fa697b"]}
            rows={[
              { name: "Normales", n: x.n - x.alerts },
              { name: "Suspectes", n: x.alerts },
            ]}
          />
          <p title="Total moins alertes, pour estimer la part non signalée.">
            {num(x.n - x.alerts)} opérations normales
          </p>
        </Panel>
        <Panel title="Niveaux de risque">
          <Chart
            height={176}
            rows={data.risk_level}
            kind="pie"
            palette={data.risk_level.map(
              (r: any) =>
                ["#10b981", "#e3cb44", "#f59e0b", "#ef4444"][
                  risks.indexOf(r.name)
                ],
            )}
          />
        </Panel>
        <Panel title="Montants à examiner">
          <Stat
            title="Montant suspect"
            Icon={TriangleAlert}
            value={num(x.suspect, 2)}
            color="orange"
            hint="Somme des montants signalés. Indique l’exposition à examiner, sans présumer d’une perte."
          />
          <p>
            {history
              ? num(x.labels) + " fraudes étiquetées"
              : "Dernière lecture à " + time(data.at) + " UTC"}
          </p>
        </Panel>
      </div>
      {history && (
        <>
          <Panel title="Volumes par type">
            <Chart rows={data.type} keys={["volume", "suspect"]} />
          </Panel>
          <Panel title="Fraudes étiquetées et alertes par type">
            <Chart rows={data.type} keys={["labels", "alerts"]} />
          </Panel>
        </>
      )}
      <Panel
        title="Dernières alertes détectées"
        side={
          <button
            onClick={() => go(3, data.runs && history ? "paysim" : undefined)}
          >
            Tout voir <ChevronRight />
          </button>
        }
      >
        <Rows data={latest} open={open} compact />
      </Panel>
    </>
  );
}
function Rows({ data, open, compact = false }: any) {
  if (!data) return <p>Lecture des opérations…</p>;
  if (!data.rows.length) return <p>Aucune opération correspondante.</p>;
  return (
    <div className="scroll">
      <table>
        <thead>
          <tr>
            {[
              "Identifiant",
              "Heure UTC",
              "Type",
              "Montant",
              "Score",
              "Risque",
              "Décision",
              "Revue",
              ...(!compact
                ? ["Expéditeur", "Destinataire", "Version", "Source"]
                : []),
            ].map((t) => (
              <th key={t}>{t}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {data.rows.slice(0, compact ? 5 : 12).map((r: any) => (
            <tr
              key={r.transaction_id}
              tabIndex={0}
              onKeyDown={(e) => e.key === "Enter" && open(r)}
              onClick={() => open(r)}
            >
              <td className="mono" title={r.transaction_id}>
                …{r.transaction_id.slice(-10)}
              </td>
              <td>{time(r.details?.ingested || r.business_time)}</td>
              <td>{label(r.type)}</td>
              <td>{num(r.amount, 2)}</td>
              <td>{pct(r.fraud_probability)}</td>
              <td>
                <span className={"tag " + r.risk_level}>
                  {label(r.risk_level)}
                </span>
              </td>
              <td>{r.prediction ? "À examiner" : "Normale"}</td>
              <td>{r.prediction ? r.review : "—"}</td>
              {!compact && (
                <>
                  <td>{r.sender}</td>
                  <td>{r.recipient}</td>
                  <td>v{r.model_version}</td>
                  <td>{label(r.source)}</td>
                </>
              )}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Sim({ job: j, refresh, go, error }: any) {
  const [o, set] = state({ count: 20, rate: 10, scenario: "mixte", kind: "" }),
    [busy, pending] = state(false);
  const active = j.state === "active",
    replay = j.mode === "replay";
  async function action(mode: string) {
    pending(true);
    try {
      await api(
        mode === "stop" ? "stop" : "start",
        mode === "stop"
          ? {}
          : { ...o, mode, kind: mode === "replay" ? "" : o.kind },
      );
      refresh();
    } catch (e) {
      error(e.message);
    } finally {
      pending(false);
    }
  }
  const steps = [
    "Génération",
    "Écriture PostgreSQL",
    "Capture Debezium",
    "Transmission Kafka",
    "Traitement Spark",
    "Écriture Delta Lake",
    "Prédiction MLlib",
    "Publication Gold",
    "Lecture du bilan",
  ];
  const evidence = [
    j.generated,
    j.inserted,
    null,
    j.kafka,
    j.spark,
    null,
    replay ? null : j.scored,
    replay ? null : j.scored,
    j.after ? j.inserted : 0,
  ];
  return (
    <>
      <Panel
        title="Configurer le flux"
        side={<span className="tag LOW">Données synthétiques</span>}
      >
        <div className="config">
          {["count", "rate"].map((k, i) => (
            <label key={k}>
              {i ? "Opérations / seconde" : "Nombre d’opérations"}
              <input
                type="number"
                min={1}
                max={i ? 500 : 1200}
                value={o[k]}
                onChange={(e) => set({ ...o, [k]: +e.target.value })}
              />
            </label>
          ))}
          <label>
            Type{" "}
            <Select
              all="Tous les types"
              items={kinds}
              value={o.kind}
              on={(kind) => set({ ...o, kind })}
            />
          </label>
          <label>
            Activité{" "}
            <Select
              name="Scénario"
              items={[
                { id: "mixte", name: "Mixte" },
                { id: "normale", name: "Normale" },
                { id: "suspecte", name: "Comportements suspects" },
              ]}
              value={o.scenario}
              on={(scenario) => set({ ...o, scenario })}
            />
          </label>
        </div>
        <div className="actions">
          <button
            className="primary"
            disabled={active || busy}
            onClick={() => action("live")}
          >
            <Play />
            Démarrer
          </button>
          <button
            disabled={!active || busy || j.draining}
            onClick={() => action("stop")}
          >
            <Square />
            Arrêter
          </button>
          <button disabled={active || busy} onClick={() => action("replay")}>
            <Repeat2 />
            Rejouer
          </button>
        </div>
        <p>
          De 1 à 1 200 opérations, à 1–500 par seconde. Le rejeu relit les clés
          initiales sans appliquer le type ni le scénario. L’arrêt termine les
          envois déjà validés.
        </p>
      </Panel>
      {!j.id ? (
        <Panel title="Prêt pour une simulation">
          <p>
            Choisissez une activité. Le premier calcul Spark peut durer
            plusieurs minutes. Le modèle décide seul des alertes.
          </p>
        </Panel>
      ) : (
        <>
          <Panel
            title={(replay ? "Rejeu" : "Direct") + " · " + time(j.start)}
            side={
              <b>
                {j.state} · {num(j.seconds, 1)} s
              </b>
            }
          >
            <progress
              max={j.count}
              value={Math.min(j.spark || 0, j.inserted)}
            />
            <p>
              {num(j.spark)} événements traités sur {num(j.count)} demandés. Les
              compteurs Kafka et Spark mesurent les offsets du flux depuis le
              lancement.
            </p>
            {j.message && <p className="error">{j.message}</p>}
            <div className="mini">
              {[
                "Générées",
                "Enregistrées",
                "Kafka",
                "Spark",
                "Analysées",
                "Alertes ajoutées",
                "Reste à traiter",
                "Retard Kafka",
              ].map((t, i) => (
                <div key={t}>
                  {t}
                  <strong>
                    {num(
                      [
                        j.generated,
                        j.inserted,
                        j.kafka,
                        j.spark,
                        j.scored,
                        j.alerts,
                        j.spark == null
                          ? null
                          : Math.max(
                              0,
                              (j.draining ? j.inserted : j.count) - j.spark,
                            ),
                        j.lag,
                      ][i],
                    )}
                  </strong>
                </div>
              ))}
            </div>
            {j.last && <p>Dernière clé émise · {j.last}</p>}
            {j.preview && (
              <div className="scroll">
                <table>
                  <thead>
                    <tr>
                      <th>Dernières insertions</th>
                      <th>Type</th>
                      <th>Montant</th>
                    </tr>
                  </thead>
                  <tbody>
                    {j.preview.map((x: any) => (
                      <tr key={x.id}>
                        <td className="mono">{x.id}</td>
                        <td>{label(x.kind)}</td>
                        <td>{num(x.amount, 2)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </Panel>
          {j.after && (
            <Panel
              title="Bilan de la session"
              side={
                <button
                  onClick={() =>
                    go(2, replay ? "test" : "live", replay ? "" : j.id)
                  }
                >
                  Transactions <ChevronRight />
                </button>
              }
            >
              <h2>
                {num(j.before.n)} → {num(j.after.n)} opérations
              </h2>
              <p>
                Volume ajouté {num(j.after.volume - j.before.volume, 2)} ·{" "}
                {num(j.alerts)} nouvelles alertes ·{" "}
                {j.version
                  ? "Random Forest v" + j.version
                  : "Aucune nouvelle prédiction"}{" "}
                · {j.seconds} s
              </p>
            </Panel>
          )}
          <Panel title="Parcours observé">
            <div className="steps">
              {steps.map((t, i) => {
                const v = evidence[i],
                  goal = j.draining ? j.inserted : j.count;
                return (
                  <div key={t}>
                    <em>0{i + 1}</em> {t}
                    <small>
                      {v === null
                        ? "Non mesurable séparément"
                        : goal && v >= goal
                          ? "Terminée"
                          : j.state === "erreur"
                            ? "Erreur ou preuve absente"
                            : v > 0
                              ? "En cours"
                              : "En attente"}
                    </small>
                  </div>
                );
              })}
            </div>
            <p>
              La publication des scores prouve l’inférence. Les étapes internes
              sans horodatage individuel ne sont pas chronométrées ici.
            </p>
          </Panel>
        </>
      )}
    </>
  );
}
function Detail({ r, close, info, refresh, error }: any) {
  const [decision, set] = state(r.review),
    d = r.details;
  const threshold =
    r.source === "live" ? info?.live : info?.models?.[r.source]?.threshold;
  async function save() {
    try {
      await api("review", { id: r.transaction_id, decision });
      refresh();
      close();
    } catch (e) {
      error(e.message);
      close();
    }
  }
  return (
    <div className="overlay" onClick={close}>
      <aside
        className="drawer"
        role="dialog"
        aria-label="Détail de transaction"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="heading">
          <h2>Fiche de transaction</h2>
          <button onClick={close}>
            <X />
          </button>
        </div>
        <p className="mono break-all">{r.transaction_id}</p>
        <h1>{num(r.amount, 2)} unités</h1>
        <p>
          {label(r.type)} · {label(r.source)} · {r.sender} → {r.recipient}
        </p>
        <Panel
          title={r.prediction ? "À examiner" : "Opération normale"}
          side={
            <span className={"tag " + r.risk_level}>{label(r.risk_level)}</span>
          }
        >
          <h2>{pct(r.fraud_probability)}</h2>
          <progress max="1" value={r.fraud_probability} />
          <p>
            Seuil {pct(threshold)} · Random Forest v{r.model_version}
          </p>
          <p>Une alerte ne confirme pas une fraude.</p>
        </Panel>
        {r.prediction === 1 && (
          <Panel title="Revue humaine">
            <div className="actions">
              <Select name="Statut" items={reviews} value={decision} on={set} />
              <button className="primary" onClick={save}>
                Enregistrer
              </button>
            </div>
            <p>
              Dernière décision · {time(r.reviewed)} UTC. La prédiction reste
              inchangée.
            </p>
          </Panel>
        )}
        <Panel title="Variables du modèle">
          <p>
            Montant {num(r.amount, 2)} · {label(r.type)} · heure UTC{" "}
            {r.business_time.slice(11, 13)} h
          </p>
          {d ? (
            <p>
              Solde initial {num(d.oldbalanceOrg, 2)} · solde destinataire{" "}
              {num(d.oldbalanceDest, 2)} · montant / (solde + 1){" "}
              {num(d.amount / (d.oldbalanceOrg + 1), 4)}
            </p>
          ) : (
            <p>
              Soldes avant opération et ratio indisponibles dans cette vue Gold.
            </p>
          )}
          <p>
            Ces entrées ne permettent pas d’attribuer la décision à une variable
            précise.
          </p>
        </Panel>
        <Panel title="Chronologie UTC">
          <p>
            Émission · {time(d?.ingested)}
            <br />
            Heure métier · {time(r.business_time)}
            <br />
            Prédiction · {time(r.prediction_timestamp)}
          </p>
        </Panel>
      </aside>
    </div>
  );
}
function Models({ info }: any) {
  const [name, choose] = state("test"),
    m = info.models[name],
    scores = info.scores.filter((s: any) => s.dataset === name);
  return (
    <>
      <Panel title="Modèle actif" side={<Tool name="MLflow" />}>
        <Select
          name="Jeu de données"
          value={name}
          on={choose}
          items={["test", "paysim"]}
        />
        {m ? (
          <>
            <h2>
              {label(m.algorithm)} · v{m.version}
            </h2>
            <p>
              {num(m.size)} opérations dans le jeu initial · Entraînement lancé
              le {time(m.date)} UTC · Seuil {pct(m.threshold)}{" "}
              {name === "test" && "· En direct " + pct(info.live)}
            </p>
            <p>
              Découpage chronologique par pas de simulation. Entraînement
              jusqu’au pas {m.train}, validation jusqu’au pas {m.validation},
              puis test. Fraction de négatifs conservée à l’entraînement{" "}
              {pct(m.fraction)}.
            </p>
          </>
        ) : (
          <p>Modèle indisponible dans MLflow.</p>
        )}
        <p>
          Le modèle utilise le montant, les deux soldes avant opération, le
          ratio montant sur solde augmenté de 1, l’heure et le type encodé. Les
          identifiants et les étiquettes sont exclus. Importance globale non
          publiée dans ces résultats.
        </p>
      </Panel>
      {["validation", "test"].map((split) => {
        const a = scores.filter((r: any) => r.split === split);
        return (
          <Panel
            key={split}
            title={
              split === "test"
                ? "Test final du modèle retenu"
                : "Comparaison sur la validation"
            }
          >
            {a.length ? (
              <>
                {split === "validation" && (
                  <Chart
                    rows={a.map((r: any) => ({
                      ...r,
                      name:
                        label(r.algorithm) +
                        " · " +
                        r.version.replace("paysim-", "").slice(0, 5),
                    }))}
                    keys={["f1", "precision_score", "recall"]}
                  />
                )}
                <div className="scroll">
                  <table>
                    <thead>
                      <tr>
                        {[
                          "Modèle",
                          "Seuil",
                          "Précision",
                          "Rappel",
                          "F1",
                          "PR-AUC",
                          "ROC-AUC",
                          "VP",
                          "FN",
                          "FP",
                          "VN",
                        ].map((t) => (
                          <th key={t}>{t}</th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {a.map((r: any, i: number) => (
                        <tr key={i}>
                          <td>
                            {label(r.algorithm)} · {split === "test" ? "v" : ""}
                            {r.version.replace("paysim-", "").slice(0, 6)}{" "}
                            {m &&
                            [m.run, m.version].includes(
                              r.version.replace("paysim-", ""),
                            )
                              ? "(actif)"
                              : ""}
                          </td>
                          {[
                            "threshold",
                            "precision_score",
                            "recall",
                            "f1",
                            "pr_auc",
                            "roc_auc",
                            "tp",
                            "fn",
                            "fp",
                            "tn",
                          ].map((k) => (
                            <td key={k}>{num(r[k], 4)}</td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </>
            ) : (
              <p>Aucun résultat publié.</p>
            )}
          </Panel>
        );
      })}
      <Panel title="Lire les résultats">
        <p>
          La précision mesure la part de fraudes étiquetées parmi les alertes.
          Le rappel mesure la part des fraudes retrouvées. F1 équilibre les
          deux. PR-AUC résume leur compromis sur différents seuils. ROC-AUC
          mesure la capacité à classer une fraude au-dessus d’une opération
          normale.
        </p>
        <p>
          La matrice compte les fraudes détectées (VP), manquées (FN), les
          fausses alertes (FP) et les opérations correctement écartées (VN).
          PaySim est synthétique. Les résultats ne prouvent pas l’efficacité
          dans une banque réelle.
        </p>
      </Panel>
    </>
  );
}

function Ops({ page, info, feed, latest, open }: any) {
  const [node, pick] = state("Kafka"),
    [teach, toggle] = state(false);
  const services = feed.services || {},
    metrics = feed.metrics || {};
  const signals: any = {
    tps: "Entrées / s",
    lag: "Retard Kafka",
    latency: "Latence max. (s)",
    duration: "Durée Spark (s)",
    events: "Événements",
    offset: "Offset traité",
    errors: "Erreurs de collecte",
    processing_errors: "Dernier signal d’erreur Spark",
  };
  const names = Object.keys(signals);
  const indicators = (
    <div className="mini">
      {names.map((k) => (
        <div key={k}>
          {signals[k]}
          <strong>{num(metrics[k]?.value, 2)}</strong>
          <small>{time(metrics[k]?.ts)}</small>
        </div>
      ))}
    </div>
  );
  if (page === 8)
    return (
      <>
        <Panel
          title="Disponibilité applicative"
          side={
            <span className="muted">Contrôles HTTP et mesures récentes</span>
          }
        >
          <div className="steps">
            {[
              "PostgreSQL",
              "Kafka",
              "Debezium",
              "Spark Streaming",
              "Airflow",
              "MLflow",
              "Superset",
              "Grafana",
            ].map((n) => (
              <div key={n}>
                <span className={"dot " + (services[n] ? "up" : "")} />
                {n}
                <small>
                  {services[n] == null
                    ? "Non mesuré"
                    : services[n]
                      ? "Disponible"
                      : "À vérifier"}
                </small>
              </div>
            ))}
          </div>
        </Panel>
        <Panel title="Dernières mesures · UTC">
          {indicators}
          <p>
            Le retard compte les événements non traités. Une erreur est datée du
            dernier signal reçu. CPU et mémoire ne sont pas exposés à
            l’application. Consultez le diagnostic Windows.
          </p>
        </Panel>
        <div className="actions">
          {Object.keys(urls).map((n) => (
            <Tool key={n} name={n} />
          ))}
        </div>
      </>
    );
  if (page === 7)
    return (
      <>
        <div className="trip">
          {["Bronze", "Silver", "Gold"].map((n) => (
            <Panel title={n} key={n}>
              <p>{nodes[n]}</p>
            </Panel>
          ))}
        </div>
        {info.quality.map((q: any) => (
          <Panel key={q.layer} title={label(q.layer) + " · " + time(q.updated)}>
            <div className="mini">
              {[
                "Brutes",
                "Valides uniques",
                "Rejets",
                "Doublons",
                "Conformité avant dédoublonnage",
              ].map((t, i) => (
                <div key={t}>
                  {t}
                  <strong>
                    {i === 4
                      ? pct(1 - q.rejection_rate)
                      : num([q.total, q.valid, q.rejected, q.duplicates][i])}
                  </strong>
                </div>
              ))}
            </div>
          </Panel>
        ))}
        <Panel title="Contrôles Great Expectations">
          {metrics.gx_checked ? (
            <>
              <p>
                Dernier contrôle du flux · {time(metrics.gx_checked.ts)} UTC ·{" "}
                {metrics.gx_success?.value === 1
                  ? "Conforme"
                  : "Anomalie détectée"}
              </p>
              <div className="mini">
                {[
                  ["gx_checked", "Lignes vérifiées"],
                  ["gx_missing", "Champs requis absents ou illisibles"],
                  ["gx_rejected", "Lignes rejetées"],
                ].map(([k, t]) => (
                  <div key={k}>
                    {t}
                    <strong>{num(metrics[k]?.value)}</strong>
                  </div>
                ))}
              </div>
              {Object.keys(metrics)
                .filter(
                  (k) => k.startsWith("gx_reason_") && metrics[k].value > 0,
                )
                .map((k) => (
                  <p key={k}>
                    {k.slice(10)} · {num(metrics[k].value)}
                  </p>
                ))}
            </>
          ) : (
            <p>En attente du premier contrôle instrumenté.</p>
          )}
          <p>
            {nodes["Great Expectations"]} Un solde manquant ou négatif, un type
            inconnu, un montant négatif ou une identité invalide peuvent
            entraîner un rejet. Une ligne peut cumuler plusieurs motifs. Les
            contrôles antérieurs ne disposent pas du détail par motif.
          </p>
        </Panel>
        <Panel title="Historique des changements">
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  {[
                    "Date UTC",
                    "Couche",
                    "Total",
                    "Valides",
                    "Rejets",
                    "Doublons",
                  ].map((t) => (
                    <th key={t}>{t}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {info.history.map((q: any, i: number) => (
                  <tr key={i}>
                    <td>{time(q.updated)}</td>
                    <td>{label(q.layer)}</td>
                    {["total", "valid", "rejected", "duplicates"].map((k) => (
                      <td key={k}>{num(q[k])}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Panel>
      </>
    );
  if (page === 9)
    return (
      <>
        <Panel title="Suivre une transaction de A à Z">
          <p>
            Dernière opération directe publiée. Ouvrez la fiche pour voir les
            données disponibles. Le chemin décrit le traitement commun, sans
            attribuer d’heure aux étapes non mesurées.
          </p>
          <Rows
            data={latest && { rows: latest.rows.slice(0, 1) }}
            open={open}
            compact
          />
          <div className="path">
            {[...paths[1], ...paths[2].slice(1, 3), "BankGuard AI"].map((n) => (
              <span key={n}>{n} › </span>
            ))}
          </div>
        </Panel>
        <Panel title="Préparer la soutenance">
          {guide.map(([q, a]) => (
            <details key={q}>
              <summary>{q}</summary>
              <p>{a}</p>
            </details>
          ))}
        </Panel>
      </>
    );
  return (
    <>
      <Panel
        title="Architecture Lambda"
        side={
          <button onClick={() => toggle(!teach)}>
            <BookOpen />
            {teach ? "Vue compacte" : "Mode pédagogique"}
          </button>
        }
      >
        {paths.map((path, i) => (
          <div key={i} className="route">
            <h4>
              {
                [
                  "Historique",
                  "Temps réel",
                  "Décision et restitution",
                  "Services transverses",
                ][i]
              }
            </h4>
            <div className="path">
              {path.map((n, j) => (
                <React.Fragment key={n}>
                  {j > 0 &&
                    i !== 3 &&
                    (i === 2 && j === 4 ? " ou " : <ChevronRight />)}
                  <button
                    className={node === n ? "primary" : ""}
                    onClick={() => pick(n)}
                  >
                    {n === "Kafka" &&
                      metrics.tps?.fresh &&
                      metrics.tps.value > 0 && (
                        <span className="dot up pulse" />
                      )}
                    {n}
                  </button>
                </React.Fragment>
              ))}
            </div>
            {teach && (
              <p>
                {
                  [
                    "Le batch prépare la référence à partir du fichier.",
                    "Une écriture validée devient un message, puis une ligne contrôlée et dédupliquée.",
                    "Les résultats reviennent dans Gold, puis PostgreSQL alimente les deux interfaces en parallèle.",
                    "Ces services orchestrent, enregistrent, contrôlent et surveillent les traitements.",
                  ][i]
                }
              </p>
            )}
          </div>
        ))}
      </Panel>
      <Panel
        title={node}
        side={
          <span className="muted">
            {services[node] == null
              ? "État individuel non mesuré"
              : services[node]
                ? "Disponible"
                : "À vérifier"}
          </span>
        }
      >
        <p>{nodes[node]}</p>
        {["Kafka", "Spark Streaming", "Debezium", "Grafana"].includes(node) &&
          indicators}
        {urls[node] && <Tool name={node} />}
      </Panel>
    </>
  );
}
function App() {
  const [logged, login] = state(false),
    [ready, setReady] = state(false),
    [err, error] = state(""),
    [page, setPage] = state(0),
    [feed, push] = state<any>({}),
    [tick, bump] = state(0),
    [f, set] = state(defaults),
    [index, move] = state(1),
    [sort, order] = state("prediction_timestamp"),
    [asc, flip] = state(false),
    [row, open] = state<any>(null),
    [light, theme] = state(localStorage.theme === "light"),
    [small, collapse] = state(innerWidth < 900),
    [online, connect] = state(false);
  const refresh = () => bump((n) => n + 1);
  document.body.className = light ? "light" : "";
  effect(() => {
    const expire = () => {
      login(false);
      open(null);
      push({});
    };
    window.addEventListener("expired", expire);
    api("info")
      .then(() => login(true))
      .catch(() => {})
      .finally(() => setReady(true));
    return () => window.removeEventListener("expired", expire);
  }, []);
  effect(() => {
    if (!logged) return;
    const s = new EventSource("/api/events");
    s.onmessage = (e) => {
      connect(true);
      push(JSON.parse(e.data));
    };
    s.onerror = () => {
      connect(false);
      api("health").catch(() => {});
    };
    const id = setInterval(refresh, 20000);
    return () => {
      clearInterval(id);
      s.close();
    };
  }, [logged]);
  effect(() => {
    refresh();
  }, [feed.job?.state]);
  effect(() => {
    const key = (e: KeyboardEvent) => {
      if (e.key === "Escape") open(null);
    };
    window.addEventListener("keydown", key);
    return () => window.removeEventListener("keydown", key);
  }, []);
  function update(values: any) {
    if (values.source)
      order(
        values.source === "paysim" ? "transaction_id" : "prediction_timestamp",
      );
    set((old) => ({ ...old, ...values }));
    move(1);
  }
  function go(p: number, source?: string, run = "") {
    if (p === 2 && f.source === "paysim") order("transaction_id");
    setPage(p);
    error("");
    open(null);
    move(1);
    if (innerWidth < 900) collapse(true);
    if (source || p === 6 || p === 9 || page === 6 || page === 9)
      set({ ...defaults, source: p === 6 ? "paysim" : source || "live", run });
    else update({ search: "" });
    window.scrollTo(0, 0);
  }
  const params = (values: any) =>
    new URLSearchParams(
      Object.entries(values)
        .filter(([k, v]) => v !== "")
        .map(([k, v]) => [k, String(v)]),
    ).toString();
  const table = page === 2 || page === 3,
    overview = page === 0 || page === 6;
  const query = params({
    ...f,
    alerts: page === 3 || overview,
    sort: table ? sort : "prediction_timestamp",
    asc: table && asc,
    page: index,
  });
  const info = useData(logged ? "info" : "", tick);
  const a = useData(
    logged && (overview || (table && f.source === "live"))
      ? "overview?" + params({ ...f, search: "" })
      : "",
    tick,
  );
  const b = useData(
    logged && (table || overview || page === 9) ? "rows?" + query : "",
    tick,
  );
  const ok =
    online &&
    Object.keys(feed.services || {}).length === 8 &&
    Object.values(feed.services).every(Boolean);
  async function submit(e: any) {
    e.preventDefault();
    error("");
    try {
      await api("login", { password: e.target.password.value });
      login(true);
      refresh();
    } catch (e) {
      error(e.message);
    }
  }
  if (!logged)
    return (
      <div className="login">
        <form onSubmit={submit}>
          <Mark />
          <h1>Supervision financière</h1>
          <p>Financial Fraud Intelligence Platform</p>
          <p>Accédez à votre espace local de détection des fraudes.</p>
          <label>
            Mot de passe administrateur Grafana
            <input
              name="password"
              autoFocus
              type="password"
              required
              autoComplete="current-password"
            />
          </label>
          {err && <p className="error">{err}</p>}
          <button className="primary" disabled={!ready}>
            Se connecter <ChevronRight />
          </button>
        </form>
      </div>
    );
  return (
    <div className={"app " + (small ? "small" : "")}>
      <aside className="nav">
        <Mark />
        <nav>
          {titles.map((t, i) => {
            const Icon = icons[i];
            return (
              <React.Fragment key={t}>
                {[0, 4, 8].includes(i) && (
                  <h4>
                    {i === 0
                      ? "Opérations"
                      : i === 4
                        ? "Données et IA"
                        : "Plateforme"}
                  </h4>
                )}
                <button
                  className={i === page ? "active" : ""}
                  title={t}
                  onClick={() => go(i)}
                >
                  <Icon />
                  <span>{t}</span>
                </button>
              </React.Fragment>
            );
          })}
        </nav>
        <div className="navfoot">
          <Shield />
          <span>
            Administrateur<small>Environnement local</small>
          </span>
        </div>
      </aside>
      <div className="content">
        <header>
          <button aria-label="Menu" onClick={() => collapse(!small)}>
            <PanelLeft />
          </button>
          <span className="crumb">
            BankGuard AI <ChevronRight /> {titles[page]}
          </span>
          <div className={"status " + (ok ? "good" : "")}>
            <span className={"dot " + (ok ? "up" : "")} />
            {ok
              ? "Système opérationnel"
              : online
                ? "Services à vérifier"
                : "Flux déconnecté"}
          </div>
          <button title="Actualiser" onClick={refresh}>
            <RefreshCw />
          </button>
          <button
            title="Changer de thème"
            onClick={() => {
              localStorage.theme = light ? "dark" : "light";
              theme(!light);
            }}
          >
            {light ? <Moon /> : <Sun />}
          </button>
          <button
            title="Déconnexion"
            onClick={async () => {
              await api("logout", {});
              location.reload();
            }}
          >
            <LogOut />
          </button>
        </header>
        <main>
          <div className="heading intro">
            <div>
              <h1>{titles[page]}</h1>
              <p>
                {
                  [
                    "Suivez les opérations et les décisions de la forêt aléatoire.",
                    "Observez la progression réelle, de l’émission à la décision.",
                    "Explorez les paiements publiés et ouvrez une ligne pour examiner son score.",
                    "Examinez les signalements sans modifier les prédictions.",
                    "Comparez les modèles sur un même jeu de données.",
                    "Sélectionnez un composant pour découvrir son rôle.",
                    "PaySim · calendrier simulé et montants sans devise.",
                    "Suivez les contrôles, les rejets et la déduplication.",
                    "Vérifiez les services et la fraîcheur des mesures.",
                    "Les repères essentiels pour expliquer BankGuard AI.",
                  ][page]
                }
              </p>
            </div>
            {page === 0 && (
              <button className="primary" onClick={() => go(1)}>
                <Play />
                Nouvelle simulation
              </button>
            )}
          </div>
          {(err || info.error || a.error || b.error) && (
            <p
              className="error"
              onClick={() => {
                error("");
                refresh();
              }}
            >
              {err || info.error || a.error || b.error} · Réessayer
            </p>
          )}
          {(overview || table) && (
            <>
              <Filters
                f={f}
                update={update}
                history={page === 6}
                runs={a.data?.runs}
              />
              <p className="context">
                <Database />
                {label(f.source)} ·{" "}
                {f.source === "live" ? "Temps réel" : "Calendrier simulé"} · UTC
                · Montants en unités du simulateur
              </p>
            </>
          )}
          {overview &&
            (a.data ? (
              <Overview
                data={a.data}
                history={page === 6}
                latest={b.data}
                open={open}
                go={go}
              />
            ) : (
              !a.error && <p>Calcul des indicateurs…</p>
            ))}
          {page === 1 && (
            <Sim job={feed.job || {}} go={go} refresh={refresh} error={error} />
          )}
          {table && (
            <Panel
              title={
                page === 3 ? "Dossiers signalés" : "Journal des opérations"
              }
              side={
                <a className="btn" href={"/api/rows?" + query + "&export=true"}>
                  <Download />
                  CSV · 500 max.
                </a>
              }
            >
              <div className="filters">
                <input
                  type="search"
                  aria-label="Identifiant"
                  placeholder="Rechercher un identifiant"
                  value={f.search}
                  onChange={(e) => update({ search: e.target.value.trim() })}
                />
                <Select
                  name="Tri"
                  items={[
                    "Prédiction",
                    "Montant",
                    "Score",
                    "Heure métier",
                    "Identifiant",
                  ].map((name, i) => ({
                    name,
                    id: [
                      "prediction_timestamp",
                      "amount",
                      "fraud_probability",
                      "business_time",
                      "transaction_id",
                    ][i],
                  }))}
                  value={sort}
                  on={(s) => {
                    order(s);
                    move(1);
                  }}
                />
                <button
                  onClick={() => {
                    flip(!asc);
                    move(1);
                  }}
                >
                  {asc ? "Croissant" : "Décroissant"}
                </button>
              </div>
              {page === 3 && info.data && (
                <p>
                  Seuils de risque ·{" "}
                  {info.data.risk
                    .map(
                      (x: number, i: number) =>
                        label(risks[i + 1]) + " ≥ " + pct(x),
                    )
                    .join(" · ")}
                  . Une alerte reste à vérifier.
                </p>
              )}
              <Rows data={b.data} open={open} />
              <div className="actions">
                <button disabled={index === 1} onClick={() => move(index - 1)}>
                  <ChevronLeft />
                  Précédent
                </button>
                Page {index}
                <button
                  disabled={!b.data?.more}
                  onClick={() => move(index + 1)}
                >
                  Suivant
                  <ChevronRight />
                </button>
              </div>
            </Panel>
          )}
          {page === 4 && info.data && <Models info={info.data} />}
          {[5, 7, 8, 9].includes(page) && info.data && (
            <Ops
              page={page}
              feed={feed}
              info={info.data}
              latest={b.data}
              open={open}
            />
          )}
          {!info.data && !info.error && <p>Lecture des données…</p>}
        </main>
      </div>
      {row && (
        <Detail
          r={row}
          close={() => open(null)}
          info={info.data}
          refresh={refresh}
          error={error}
        />
      )}
    </div>
  );
}
createRoot(document.getElementById("root")!).render(<App />);
