import { StrictMode, useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  Activity,
  BookOpen,
  Check,
  ChevronDown,
  CircleHelp,
  Database,
  Inbox,
  Layers3,
  Pause,
  Play,
  Radio,
  Send,
  Waves,
} from "lucide-react";
import "./playground.css";

type Payload = {
  id: string;
  number: string;
  text: string;
  created_at: string;
  application_id?: string;
  tenant_id?: string;
  encounter_id?: string;
  version?: string;
};
type Outgoing = {
  application_id: string;
  sequence: string;
  event_id: string;
  body: string;
  created_at: string;
  sent_at: string | null;
  attempts: number;
  last_error: string | null;
  partition_id: number | null;
  kafka_offset: string | null;
  stage?: "local" | "central" | "handed_off" | "sent";
  handed_off_at?: string | null;
  tenant_id?: string;
  encounter_id?: string;
  source_version?: string;
};
type Incoming = {
  id: string;
  payload: Payload;
  received_at: string;
  applied_at?: string;
  partition_id: number;
  kafka_offset: string;
};
type Group = {
  group_id: string;
  label: string;
  enabled: boolean;
  status: string;
  error: string | null;
  received: number;
  waiting: number;
  messages: Incoming[];
  buffered: number;
  streams: {
    application_id: string;
    tenant_id: string;
    encounter_id: string;
    last_version: string;
    buffered: number;
  }[];
};
type State = {
  instance: string;
  revision: number;
  topic: string;
  producer_enabled: boolean;
  producer: { status: string; error: string | null };
  counts: { created: number; sent: number; queued: number };
  messages: Outgoing[];
  groups: Group[];
  local?: {
    application_id: string;
    counts: { created: number; pending: number; handed_off: number };
    streams: {
      tenant_id: string;
      encounter_id: string;
      last_version: string;
    }[];
  };
  central?: {
    available: boolean;
    error: string | null;
    last_seen_at: string | null;
    producer_enabled: boolean;
    producer: { status: string; error: string | null };
  };
  ordering?: {
    ordering_key: string;
    encounter_id: string;
    expected_version: string;
    next_queued_version: string | null;
  }[];
};
const encounterName = (id: string) => id.replace(/^encounter-/, "Encounter ");
const title = (
  id: string | undefined,
  version: string | undefined,
  eventId: string,
) =>
  id && version
    ? `${encounterName(id)} · v${version}`
    : `Earlier message ${eventId.slice(0, 8)}`;
const number = (value: number) => value.toLocaleString();
const time = (value: string) =>
  new Date(value).toLocaleTimeString([], {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });

function Power({
  enabled,
  disabled,
  name,
  onClick,
}: {
  enabled: boolean;
  disabled: boolean;
  name: string;
  onClick: () => void;
}) {
  return (
    <button
      className="power-control"
      role="switch"
      aria-checked={enabled}
      aria-label={`${name} on`}
      disabled={disabled}
      onClick={onClick}
    >
      <span className={`power-track ${enabled ? "on" : ""}`}>
        <span />
      </span>
      <span>{enabled ? "On" : "Off"}</span>
      {enabled ? (
        <Pause size={14} aria-hidden="true" />
      ) : (
        <Play size={14} aria-hidden="true" />
      )}
    </button>
  );
}

function App() {
  const [state, setState] = useState<State | null>(null);
  const [connection, setConnection] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [selected, setSelected] = useState("");
  const [filter, setFilter] = useState<"all" | "queued">("all");
  const [guideOpen, setGuideOpen] = useState(false);
  const [encounterId, setEncounterId] = useState("encounter-1001");
  const cursor = useRef({ instance: "", revision: -1 });
  const pendingSaves = useRef(new Map<string, string>());
  useEffect(() => {
    const stream = new EventSource("/api/stream");
    stream.addEventListener("state", (event) => {
      const next = JSON.parse((event as MessageEvent).data) as State;
      if (
        next.instance === cursor.current.instance &&
        next.revision <= cursor.current.revision
      )
        return;
      cursor.current = { instance: next.instance, revision: next.revision };
      setState(next);
      setConnection(true);
    });
    stream.addEventListener("unavailable", () => setConnection(false));
    stream.onerror = () => setConnection(false);
    return () => stream.close();
  }, []);
  const group =
    state?.groups.find((item) => item.group_id === selected) ||
    state?.groups[0];
  const locked = busy || !connection;
  const remoteLocked = locked || state?.central?.available === false;
  async function action(path: string, body: object, success: string) {
    setBusy(true);
    setError("");
    setNotice("");
    const count =
      path === "/api/messages" ? (body as { count: number }).count : undefined;
    const pendingKey = `${encounterId}:${count}`;
    if (count !== undefined) {
      if (!pendingSaves.current.has(pendingKey))
        pendingSaves.current.set(pendingKey, crypto.randomUUID());
      body = {
        ...body,
        request_id: pendingSaves.current.get(pendingKey),
        encounter: { tenant_id: "demo-customer", encounter_id: encounterId },
      };
    }
    try {
      const response = await fetch(path, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      const result = await response.json();
      if (count !== undefined && (response.ok || response.status < 500))
        pendingSaves.current.delete(pendingKey);
      if (!response.ok)
        throw new Error(result.error || "The action could not be confirmed.");
      setNotice(
        count !== undefined && result.first_version
          ? `${count} ${count === 1 ? "message" : "messages"} saved for ${encounterName(encounterId)}: ${result.first_version === result.last_version ? `version ${result.first_version}` : `versions ${result.first_version}–${result.last_version}`}.`
          : success,
      );
    } catch (failure) {
      setError(
        failure instanceof Error
          ? failure.message +
              (count !== undefined && pendingSaves.current.has(pendingKey)
                ? " Retry the same send button to reuse this save request safely."
                : "")
          : "The action could not be confirmed. Check the connection before trying again.",
      );
    } finally {
      setBusy(false);
    }
  }
  const producerOff = state && !state.producer_enabled;
  const sourceVersion =
    state?.local?.streams?.find(
      (s) => s.tenant_id === "demo-customer" && s.encounter_id === encounterId,
    )?.last_version || "0";
  const appliedVersion =
    group?.streams?.find(
      (s) =>
        s.application_id === "demo-producer" &&
        s.tenant_id === "demo-customer" &&
        s.encounter_id === encounterId,
    )?.last_version || "0";
  const outgoing =
    state?.messages.filter((message) => filter === "all" || !message.sent_at) ||
    [];
  return (
    <div className="playground">
      <header className="site-header">
        <a className="brand" href="/" aria-label="Fiber messaging demo">
          <span className="brand-symbol">
            <Waves size={26} strokeWidth={2.4} />
          </span>
          <strong>
            fiber<span> / event lab</span>
          </strong>
        </a>
        <span className="header-label">Messaging playground</span>
        <span className={`live-indicator ${connection ? "connected" : ""}`}>
          <i />
          {connection ? "Live connection" : "Reconnecting"}
        </span>
      </header>
      <main>
        <div className="intro">
          <div>
            <div className="eyebrow">
              <span className="small-cross" aria-hidden="true">
                +
              </span>{" "}
              A HANDS-ON EVENT HUBS DEMO
            </div>
            <h1>
              Messages <span>in motion.</span>
            </h1>
            <p>
              Send a message. Break the connection. Watch it find its way back.
            </p>
          </div>
          <a
            href="#how-it-works"
            className="learn-link"
            onClick={() => setGuideOpen(true)}
          >
            <BookOpen size={17} /> How it works
          </a>
        </div>
        <div
          className="transport-strip"
          aria-label="Message path: application outbox to central intake to Event Hubs to consumer groups"
        >
          <div className="transport-node source-node">
            <span className="transport-icon">
              <Database size={23} />
            </span>
            <span>
              <strong>Application saves</strong>
              <small>Local database + outbox</small>
            </span>
          </div>
          <div
            className={`transport-link ${producerOff ? "paused" : ""} ${connection && !producerOff && (state?.local?.counts.pending || 0) > 0 ? "transmitting" : ""}`}
            aria-hidden="true"
          >
            <span />
            <i />
            <span />
          </div>
          <div className="transport-node source-node">
            <span className="transport-icon">
              <Database size={23} />
            </span>
            <span>
              <strong>Central intake saves</strong>
              <small>Shared PostgreSQL queue</small>
            </span>
          </div>
          <div
            className={`transport-link ${state?.central?.available && state.central.producer_enabled && state.counts.queued > 0 ? "transmitting" : ""} ${state?.central && !state.central.producer_enabled ? "paused" : ""}`}
            aria-hidden="true"
          >
            <span />
            <i />
            <span />
          </div>
          <div className="transport-node broker-node">
            <span className="transport-icon">
              <Radio size={24} />
            </span>
            <span>
              <strong>Event Hubs stores</strong>
              <small>
                <code>{state?.topic || "demo-messages"}</code> · Kafka
              </small>
            </span>
          </div>
          <div
            className={`transport-link ${connection && group?.enabled && group.status === "listening" && group.waiting > 0 ? "transmitting" : ""} ${group && !group.enabled ? "paused" : ""}`}
            aria-hidden="true"
          >
            <span />
            <i />
            <span />
          </div>
          <div className="transport-node destination-node">
            <span className="transport-icon">
              <Layers3 size={24} />
            </span>
            <span>
              <strong>Each group receives</strong>
              <small>Its own copy. Its own pace.</small>
            </span>
          </div>
        </div>
        {!connection && (
          <div className="alert error" role="alert">
            {state
              ? "The application connection or its database is unavailable. New saves cannot be confirmed until it reconnects."
              : "Connecting to the local demo. Start it with make web if it is not running."}
          </div>
        )}
        {connection && state?.central?.available === false && (
          <div className="alert central-warning" role="status">
            Central intake is unavailable. You can still create messages: they
            wait in the application's local outbox. Central and consumer
            information{" "}
            {state.central.last_seen_at
              ? `was last checked at ${time(state.central.last_seen_at)}`
              : "has not loaded yet"}
            .
          </div>
        )}
        <div className="feedback" aria-live="polite">
          {error ? (
            <span className="error-text">{error}</span>
          ) : notice ? (
            <span>
              <Check size={15} />
              {notice}
            </span>
          ) : (
            <span>
              <CircleHelp size={16} /> Start with one message, then switch a
              worker off to see where messages wait.
            </span>
          )}
        </div>
        <div className="split-view">
          <section
            className="pane producer-pane"
            aria-labelledby="producer-title"
          >
            <div className="pane-heading">
              <div className="pane-icon">
                <Send size={21} />
              </div>
              <div>
                <span className="eyebrow">APPLICATION SENDER</span>
                <h2 id="producer-title">Producer</h2>
              </div>
              <Power
                enabled={state?.producer_enabled ?? true}
                disabled={locked}
                name="Producer"
                onClick={() =>
                  action(
                    "/api/producer",
                    { enabled: !state!.producer_enabled },
                    state!.producer_enabled
                      ? "Application sender turned off. New messages will wait locally."
                      : "Application sender turned on. The local outbox will retry automatically.",
                  )
                }
              />
            </div>
            <p className="pane-description">
              Creating a message saves it here first. The application sender
              hands it to central intake, which delivers it to Event Hubs.
            </p>
            <div className="action-area">
              <div className="encounter-control">
                <label htmlFor="encounter">Create updates for</label>
                <div className="select-wrap">
                  <select
                    id="encounter"
                    value={encounterId}
                    disabled={locked}
                    onChange={(event) => setEncounterId(event.target.value)}
                  >
                    <option value="encounter-1001">Encounter 1001</option>
                    <option value="encounter-1002">Encounter 1002</option>
                  </select>
                  <ChevronDown size={16} aria-hidden="true" />
                </div>
                <span>Next update: v{String(BigInt(sourceVersion) + 1n)}</span>
              </div>
              <div className="send-actions">
                <button
                  className="send-primary"
                  disabled={locked}
                  onClick={() =>
                    action(
                      "/api/messages",
                      { count: 1 },
                      "1 message saved in the application database and outbox.",
                    )
                  }
                >
                  <Send size={17} /> Send 1 message
                </button>
                <button
                  className="send-secondary"
                  disabled={locked}
                  onClick={() =>
                    action(
                      "/api/messages",
                      { count: 100 },
                      "100 messages saved in the application database and outbox.",
                    )
                  }
                >
                  <Layers3 size={18} /> Send 100 messages
                </button>
              </div>
              <div className={`explanation ${producerOff ? "paused" : ""}`}>
                <span
                  className={`status-dot ${producerOff ? "paused" : state?.producer.status === "error" ? "failed" : ""}`}
                />
                <span>
                  {producerOff ? (
                    <>
                      <strong>Application sender is off.</strong> New messages
                      stay in the local outbox until you turn it on.
                    </>
                  ) : state?.producer.status === "error" ? (
                    <>
                      <strong>Handoff failed.</strong> Messages stay saved
                      locally and will retry automatically.
                    </>
                  ) : (
                    <>
                      <strong>Application sender is on.</strong> Local messages
                      are handed to central intake automatically.
                    </>
                  )}
                </span>
              </div>
              {state?.producer.error && (
                <div className="inline-error" role="alert">
                  {state.producer.error}
                </div>
              )}
              <div className="central-control">
                <span>
                  <strong>Central publisher</strong>
                  <small>Off pauses central queue → Event Hubs.</small>
                </span>
                <Power
                  enabled={state?.central?.producer_enabled ?? true}
                  disabled={remoteLocked}
                  name="Central publisher"
                  onClick={() =>
                    action(
                      "/api/central-producer",
                      { enabled: !state!.central!.producer_enabled },
                      state!.central!.producer_enabled
                        ? "Central publisher off. Accepted messages wait centrally."
                        : "Central publisher on. Its queue will drain to Event Hubs.",
                    )
                  }
                />
              </div>
              {state?.central?.producer.error && (
                <div className="inline-error" role="alert">
                  Central publisher: {state.central.producer.error}
                </div>
              )}
              {state?.ordering
                ?.filter(
                  (s) =>
                    s.next_queued_version &&
                    BigInt(s.next_queued_version) > BigInt(s.expected_version),
                )
                .map((s) => (
                  <p className="ordering-warning" key={s.ordering_key}>
                    {encounterName(s.encounter_id)} is waiting for v
                    {s.expected_version} before v{s.next_queued_version} can be
                    sent.
                  </p>
                ))}
            </div>
            <div className="stats">
              <div>
                <strong>{number(state?.local?.counts.pending || 0)}</strong>
                <span>Waiting locally</span>
              </div>
              <div className={state?.counts.queued ? "highlight" : ""}>
                <strong>{number(state?.counts.queued || 0)}</strong>
                <span>Waiting centrally</span>
              </div>
              <div>
                <strong>{number(state?.counts.sent || 0)}</strong>
                <span>Sent to Event Hubs</span>
              </div>
            </div>
            <div className="feed-heading">
              <h3>
                <Activity size={17} /> Outgoing messages
              </h3>
              <div className="filter-tabs" aria-label="Message filter">
                <button
                  aria-pressed={filter === "all"}
                  onClick={() => setFilter("all")}
                >
                  All
                </button>
                <button
                  aria-pressed={filter === "queued"}
                  onClick={() => setFilter("queued")}
                >
                  Waiting
                </button>
              </div>
            </div>
            <div
              className="message-feed"
              tabIndex={0}
              aria-label="Outgoing messages"
            >
              {!outgoing.length ? (
                <div className="empty-state">
                  <Send size={25} />
                  <h4>
                    {filter === "queued"
                      ? "Nothing waiting to send"
                      : "Your first message starts here"}
                  </h4>
                  <p>
                    {filter === "queued"
                      ? "Messages that cannot be delivered will wait here."
                      : "Click Send 1 message and follow it to the other side."}
                  </p>
                </div>
              ) : (
                outgoing.map((message) => (
                  <details className="message-row" key={message.event_id}>
                    <summary>
                      <span
                        className={`message-mark ${message.sent_at ? "sent" : "queued"}`}
                      >
                        {message.sent_at ? <Check size={14} /> : <span>·</span>}
                      </span>
                      <span className="message-copy">
                        <strong>
                          {title(
                            message.encounter_id,
                            message.source_version,
                            message.event_id,
                          )}
                        </strong>
                        <span>{message.body}</span>
                      </span>
                      <span className="message-meta">
                        <span
                          className={`tag ${message.sent_at ? "sent" : "queued"}`}
                        >
                          {message.sent_at
                            ? "Sent"
                            : message.stage === "handed_off"
                              ? "Handed off"
                              : message.last_error
                                ? "Will retry"
                                : message.stage === "local"
                                  ? "Queued locally"
                                  : "Queued centrally"}
                        </span>
                        <time>{time(message.created_at)}</time>
                      </span>
                      <ChevronDown size={14} />
                    </summary>
                    <div className="message-details">
                      <p>
                        {message.sent_at
                          ? `Event Hubs accepted this message at ${time(message.sent_at)}. Partition ${message.partition_id}, offset ${message.kafka_offset}.`
                          : message.stage === "local"
                            ? "Saved in the application database and local outbox. Waiting for central intake to confirm acceptance."
                            : message.stage === "handed_off"
                              ? "Central intake confirmed this handoff. Broker delivery is not shown in the latest central history."
                              : "Saved in the central PostgreSQL queue. It stays here until Event Hubs acknowledges delivery."}
                      </p>
                      {message.last_error && (
                        <p className="error-text">
                          Last send failed: {message.last_error}
                        </p>
                      )}
                      <code>{message.event_id}</code>
                      {message.source_version && (
                        <p>
                          Tenant: {message.tenant_id} · Encounter:{" "}
                          {message.encounter_id} · Source version:{" "}
                          {message.source_version}. This version keeps its place
                          across retries.
                        </p>
                      )}
                      {message.handed_off_at && (
                        <p>
                          Central handoff confirmed:{" "}
                          {time(message.handed_off_at)}.
                        </p>
                      )}
                      <p>
                        Sending application:{" "}
                        {message.application_id || "demo-producer"}
                      </p>
                    </div>
                  </details>
                ))
              )}
            </div>
            <p className="feed-footnote">
              Latest created first · up to 100 recent messages. Versions
              increase independently for each encounter. Earlier messages remain
              saved.
            </p>
          </section>
          <section
            className="pane consumer-pane"
            aria-labelledby="consumer-title"
          >
            <div className="pane-heading">
              <div className="pane-icon">
                <Inbox size={22} />
              </div>
              <div>
                <span className="eyebrow">LISTEN & CATCH UP</span>
                <h2 id="consumer-title">Consumer</h2>
              </div>
              <Power
                enabled={group?.enabled ?? true}
                disabled={remoteLocked || !group}
                name={group ? `${group.label} consumer` : "Consumer"}
                onClick={() =>
                  group &&
                  action(
                    `/api/groups/${encodeURIComponent(group.group_id)}`,
                    { enabled: !group.enabled },
                    group.enabled
                      ? `${group.label} turned off. Its messages will wait in Event Hubs.`
                      : `${group.label} turned on. It will continue from its saved position.`,
                  )
                }
              />
            </div>
            <p className="pane-description">
              Each consumer group gets its own copy and remembers where it
              stopped.
            </p>
            <div
              className="group-selector"
              role="group"
              aria-label="Consumer groups"
            >
              {state?.groups.map((item) => (
                <button
                  key={item.group_id}
                  aria-pressed={item.group_id === group?.group_id}
                  onClick={() => setSelected(item.group_id)}
                >
                  <span>
                    <i
                      className={`status-dot ${!item.enabled ? "paused" : item.status === "error" ? "failed" : item.status !== "listening" ? "connecting" : ""}`}
                    />
                    {item.label}
                  </span>
                  <small>
                    {number(item.received)} processed
                    {!item.enabled ? " · Off" : ""}
                  </small>
                </button>
              ))}
            </div>
            <p className="ordering-progress">
              {encounterName(encounterId)} · processed through{" "}
              <strong>v{appliedVersion}</strong>
            </p>
            <div
              className={`explanation consumer-explanation ${group && !group.enabled ? "paused" : ""}`}
            >
              <span
                className={`status-dot ${group && !group.enabled ? "paused" : group?.status === "error" ? "failed" : group?.status !== "listening" ? "connecting" : ""}`}
              />
              <span>
                {group && !group.enabled ? (
                  <>
                    <strong>{group.label} is off.</strong> Other groups keep
                    receiving. Turn it on to catch up.
                  </>
                ) : group?.status === "error" ? (
                  <>
                    <strong>Connection failed.</strong> Saved progress is kept.
                    This group will reconnect automatically.
                  </>
                ) : group?.status !== "listening" ? (
                  <>
                    <strong>Connecting to Event Hubs.</strong> Waiting to join
                    this consumer group.
                  </>
                ) : (
                  <>
                    <strong>{group.label} is listening.</strong> Incoming
                    messages appear below automatically.
                  </>
                )}
              </span>
            </div>
            {group?.error && (
              <div className="inline-error" role="alert">
                {group.error}
              </div>
            )}
            {group?.streams
              ?.filter((s) => s.buffered > 0)
              .map((s) => (
                <p
                  className="ordering-warning"
                  key={`${s.application_id}:${s.tenant_id}:${s.encounter_id}`}
                >
                  {encounterName(s.encounter_id)}: {s.buffered} saved{" "}
                  {s.buffered === 1 ? "update is" : "updates are"} waiting for v
                  {String(BigInt(s.last_version) + 1n)}. Other encounters can
                  continue.
                </p>
              ))}
            <div className="stats consumer-stats">
              <div>
                <strong>{number(group?.received || 0)}</strong>
                <span>Processed by {group?.label || "this group"}</span>
              </div>
              <div className={group?.waiting ? "highlight" : ""}>
                <strong>{number(group?.waiting || 0)}</strong>
                <span>Waiting to process</span>
              </div>
            </div>
            <div className="feed-heading">
              <h3>
                <Activity size={17} /> Processed messages
              </h3>
              <span className="feed-group-label">
                {group?.label || "Group A"}
              </span>
            </div>
            <div
              className="message-feed"
              tabIndex={0}
              aria-label={`${group?.label || "Consumer"} incoming messages`}
            >
              {!group?.messages.length ? (
                <div className="empty-state">
                  <Inbox size={27} />
                  <h4>
                    {group && !group.enabled
                      ? "This group is taking a break"
                      : "Ready for incoming messages"}
                  </h4>
                  <p>
                    {group && !group.enabled
                      ? "Messages stay in Event Hubs while this consumer is off."
                      : "Send a message on the left. Both groups can receive it independently."}
                  </p>
                </div>
              ) : (
                group.messages.map((message) => (
                  <details className="message-row" key={message.id}>
                    <summary>
                      <span className="message-mark received">
                        <Check size={14} />
                      </span>
                      <span className="message-copy">
                        <strong>
                          {title(
                            message.payload.encounter_id,
                            message.payload.version,
                            message.payload.id,
                          )}
                        </strong>
                        <span>{message.payload.text}</span>
                      </span>
                      <span className="message-meta">
                        <span className="tag received">Processed</span>
                        <time>
                          {time(message.applied_at || message.received_at)}
                        </time>
                      </span>
                      <ChevronDown size={14} />
                    </summary>
                    <div className="message-details">
                      <p>
                        {message.payload.version
                          ? `Processed in encounter version order by ${group.label}.`
                          : `Saved before encounter ordering was introduced.`}{" "}
                        The incoming copy is saved before advancing the Kafka
                        reading position. Partition {message.partition_id},
                        offset {message.kafka_offset}.
                      </p>
                      <pre>{JSON.stringify(message.payload, null, 2)}</pre>
                    </div>
                  </details>
                ))
              )}
            </div>
            <p className="feed-footnote">
              Latest processed first · up to 100 messages. Each encounter is
              applied v1, v2, v3… independently; the newest appears at the top.
            </p>
          </section>
        </div>
        <details
          id="how-it-works"
          className="how-it-works"
          open={guideOpen}
          onToggle={(event) => setGuideOpen(event.currentTarget.open)}
        >
          <summary>
            <span>
              <BookOpen size={18} /> What happens behind the scenes
            </span>{" "}
            <ChevronDown size={17} />
          </summary>
          <div className="explain-grid">
            <div>
              <Database size={22} />
              <h3>Save locally first</h3>
              <p>
                Creating messages saves the application's records and an
                outgoing batch together in one database transaction. If either
                save fails, neither is kept. The sender retries that same batch
                until central intake confirms its own durable save. Each
                encounter's next version is assigned in that same transaction.
              </p>
            </div>
            <div>
              <Layers3 size={22} />
              <h3>Hand off centrally</h3>
              <p>
                Central intake saves its own copy before replying. The local
                outbox is then marked handed off. A separate central publisher
                retries delivery to Event Hubs. Pausing either sender shows
                which queue is responsible for waiting messages. A missing or
                failed version holds only that encounter's later updates.
              </p>
            </div>
            <div>
              <Check size={22} />
              <h3>Resume safely</h3>
              <p>
                Each consumer group reads independently and processes each
                encounter in version order. An early update waits in a durable
                inbox until its missing predecessor arrives. Repeated event IDs
                do not repeat processing. The Kafka position advances only after
                a durable save.
              </p>
            </div>
          </div>
          <p className="demo-limits">
            Pause controls simulate worker outages. They do not shut down the
            whole application or Event Hubs. A send already in progress can
            finish while a worker turns off. The application's database must be
            available to create messages. If central intake is down, locally
            saved messages wait and retry. Earlier central history is preserved;
            it is not copied back into the new application database. Consumer
            catch-up depends on Event Hubs retention; the local emulator is
            temporary and loses its event log when restarted. The browser
            receives updates through server-sent events.
          </p>
          <details className="technical">
            <summary>Connection details</summary>
            <p>
              Topic: <code>{state?.topic}</code> · 2 partitions · KafkaJS
              clients using the Event Hubs emulator.
            </p>
            <p>
              Kafka key: sending application + tenant + encounter. Versions
              start at 1 for each stream. Existing unsequenced history stays
              labeled as earlier messages. Keep the partition count stable while
              ordered traffic is active.
            </p>
            {state?.groups.map((item) => (
              <p key={item.group_id}>
                {item.label}: <code>{item.group_id}</code>
              </p>
            ))}
          </details>
        </details>
        <footer className="site-footer">
          <span>
            <Waves size={16} /> Built for curiosity. Running locally.
          </span>
          <span>Simple messages. Real Kafka delivery.</span>
        </footer>
      </main>
    </div>
  );
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
