//! The bounded values of the catalog's attributes. A release can add a
//! value. Renaming or removing one is a breaking change.

/// Declares a bounded attribute: an enum whose variants each name one value.
macro_rules! attribute {
    ($(#[$meta:meta])* $name:ident { $($(#[$variant_meta:meta])* $variant:ident => $value:literal,)* }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        pub enum $name {
            $(
                #[doc = concat!("`", $value, "`")]
                $(#[$variant_meta])*
                $variant,
            )*
        }

        impl $name {
            /// The attribute's value.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $value,)*
                }
            }
        }
    };
}

attribute! {
    /// The listener a request reached, for `interface`.
    Interface {
        /// The MCP endpoint and its metadata routes.
        Mcp => "mcp",
        /// The private gRPC interface.
        Grpc => "grpc",
        /// The authorization server and Provider callbacks.
        Auth => "auth",
        /// The internal directory-lifecycle listener.
        Lifecycle => "lifecycle",
    }
}

attribute! {
    /// How a request ended, for `outcome`.
    RequestOutcome {
        Ok => "ok",
        /// The caller's fault, such as a 4xx status.
        ClientError => "client_error",
        /// The server's fault, such as a 5xx status or a broken body.
        ServerError => "server_error",
    }
}

attribute! {
    /// How a Program compile ended, for `outcome`.
    CompileOutcome {
        Ok => "ok",
        /// The Program did not compile or failed admission.
        Rejected => "rejected",
        TimedOut => "timed_out",
        /// The compiler was busy, stopped or failed, or the database did.
        Unavailable => "unavailable",
    }
}

attribute! {
    /// Why Coral stopped a Program before it returned, for `outcome`.
    TerminationReason {
        Canceled => "canceled",
        TimedOut => "timed_out",
        Interrupted => "interrupted",
        MemoryLimitExceeded => "memory_limit_exceeded",
        CpuLimitExceeded => "cpu_limit_exceeded",
    }
}

attribute! {
    /// Whether a Principal is a User or an Agent, for `principal.kind`.
    PrincipalKind {
        User => "user",
        Agent => "agent",
    }
}

attribute! {
    /// A Program Run's terminal state, for `run.status`.
    RunStatus {
        Succeeded => "succeeded",
        Failed => "failed",
        Canceled => "canceled",
        TimedOut => "timed_out",
        Interrupted => "interrupted",
    }
}

attribute! {
    /// One phase of a Program Run, for `run.phase`.
    RunPhase {
        Execute => "execute",
        Complete => "complete",
        Terminate => "terminate",
    }
}

attribute! {
    /// How a read from a Secret Store ended, for `outcome`.
    SecretStoreRead {
        Read => "read",
        Unreachable => "unreachable",
        EntryNotFound => "entry_not_found",
        KeyNotFound => "key_not_found",
        PermissionDenied => "permission_denied",
        MalformedResponse => "malformed_response",
        NeedsEnterprise => "needs_enterprise",
        KindMissing => "kind_missing",
    }
}

attribute! {
    /// The protocol of a Provider Tool, for `provider.protocol`.
    ProviderProtocol {
        Http => "http",
        Mcp => "mcp",
        /// A Tool Coral serves itself.
        Builtin => "builtin",
        /// A Private or Shared Tool Coral performs by running its body in the Run.
        Code => "code",
    }
}

attribute! {
    /// Whether a Tool reads or changes provider state, for `tool.effect`.
    ToolEffect {
        /// The Tool declares itself read-only.
        Read => "read",
        Write => "write",
    }
}

attribute! {
    /// How a Tool Invocation ended, for `invocation.result_kind`.
    InvocationEnd {
        UpstreamOutcome => "upstream_outcome",
        CoralFailure => "coral_failure",
        RunTerminated => "run_terminated",
        Indeterminate => "indeterminate",
        /// The Invocation ended without a result.
        HostDefect => "host_defect",
    }
}

attribute! {
    /// A gate a Tool Invocation passes before its Dispatch Fence, for
    /// `gate.kind`.
    GateKind {
        Authority => "authority",
        Account => "account",
        Approval => "approval",
    }
}

attribute! {
    /// How a request to an Upstream Service ended, for `outcome`.
    UpstreamOutcome {
        /// A complete response, whatever its status.
        Response => "response",
        /// The response was larger than Coral keeps.
        TooLarge => "too_large",
        /// No complete response.
        Failed => "failed",
    }
}

attribute! {
    /// The database, for `db.system`.
    DbSystem {
        Sqlite => "sqlite",
        Postgresql => "postgresql",
    }
}

attribute! {
    /// How a database transaction ended, for `outcome`.
    TransactionOutcome {
        Committed => "committed",
        RolledBack => "rolled_back",
        /// The commit failed or was abandoned before it answered.
        Failed => "failed",
    }
}

attribute! {
    /// What a Program Run kept, for `output.kind`.
    OutputKind {
        FinalValue => "final_value",
        Emission => "emission",
        Log => "log",
        /// A Tool Invocation's result.
        Result => "result",
    }
}

attribute! {
    /// A kind of telemetry signal, for `signal.kind`.
    SignalKind {
        Span => "span",
        Log => "log",
        Metric => "metric",
    }
}

attribute! {
    /// Why Coral dropped a signal, for `drop.reason`.
    DropReason {
        /// The export queue was full.
        QueueFull => "queue_full",
        /// The exporter failed to send it.
        ExportFailed => "export_failed",
    }
}

attribute! {
    /// The database entry point acquiring a connection, for `operation`.
    AcquisitionOperation {
        BeginWrite => "begin_write",
        BeginReadSnapshot => "begin_read_snapshot",
        Execute => "execute",
        FetchOptional => "fetch_optional",
        FetchAll => "fetch_all",
        Ping => "ping",
    }
}

attribute! {
    /// How a database acquisition ended, for `outcome`.
    AcquisitionOutcome {
        Ready => "ready",
        Failed => "failed",
        Canceled => "canceled",
    }
}

attribute! {
    /// The bounded kind of work sent to the TypeScript compiler.
    CompilerOperation {
        Program => "program",
        AuthoredTool => "authored_tool",
        Analysis => "analysis",
    }
}
attribute! {
    /// A compiler request's outcome, including queue admission failures.
    CompilerOutcome {
        Ok => "ok",
        Rejected => "rejected",
        QueueFull => "queue_full",
        TimedOut => "timed_out",
        Stopped => "stopped",
        Failed => "failed",
    }
}

attribute! {
    /// Why the compiler worker built a replacement isolate, for `build.reason`.
    CompilerBuildReason {
        /// The previous isolate's JavaScript ended abnormally.
        Fault => "fault",
        /// The previous isolate outgrew its recycle threshold.
        Recycle => "recycle",
        /// An earlier replacement failed, so a request built it.
        Retry => "retry",
    }
}

attribute! {
    /// Whether a compiler isolate build succeeded, for `outcome`.
    CompilerBuildOutcome {
        Ok => "ok",
        Failed => "failed",
    }
}

attribute! {
    /// The path to a catalog's first successful search projection.
    VisibilityPath {
        Initial => "initial",
        Retried => "retried",
    }
}

attribute! {
    /// How one write of the search Embedder ended, for `outcome`.
    EmbedBatchOutcome {
        /// Its vectors were written.
        Ok => "ok",
        /// The model or the database failed it.
        Failed => "failed",
    }
}

attribute! {
    /// The independently bounded worker queue's production purpose.
    CompilerRole {
        Run => "run",
        Authoring => "authoring",
    }
}

attribute! {
    /// How a Sub-agent Turn ended, for `sub_agent.turn.outcome`.
    SubAgentTurnOutcome {
        /// The model answered.
        Completed => "completed",
        Failed => "failed",
        Canceled => "canceled",
        /// The Coral Instance that ran it stopped first.
        Interrupted => "interrupted",
    }
}

attribute! {
    /// How a call to a Sub-agent's model ended, after its retries, for
    /// `outcome`.
    ModelCallOutcome {
        Ok => "ok",
        /// The model server gave no answer.
        Unreachable => "unreachable",
        TooManyRequests => "429",
        /// A 5xx status.
        ServerError => "5xx",
        /// Another refusal, or an answer that is not a chat completion.
        Other => "other",
    }
}

attribute! {
    /// A kind of token a model call used, for `gen_ai.token.type`.
    TokenType {
        /// Input not read from the model server's cache.
        Input => "input",
        CachedInput => "cached_input",
        Output => "output",
    }
}

attribute! {
    /// Whether a Sub-agent compacted its thread, for `outcome`.
    CompactionOutcome {
        Done => "done",
        Skipped => "skipped",
    }
}

attribute! {
    /// Why a push service did not accept a Web Push, for `failure.code`.
    WebPushFailure {
        /// A 404 or 410: the Notification Subscription ended.
        Gone => "gone",
        /// A status that no later attempt can change.
        Refused => "refused",
        /// A status that a later attempt may change, such as 429 or 503.
        Busy => "busy",
        /// The host is no longer allowed, or DNS gave a refused address.
        Blocked => "blocked",
        /// No answer within the deadline.
        Timeout => "timeout",
        /// No HTTP status arrived.
        Network => "network",
    }
}

attribute! {
    /// Which credential admitted a Run Executor, for `run_executor.kind`.
    RunExecutorKind {
        /// A local child that this Coral Instance started.
        Local => "local",
        /// A Run Executor that dialed in with an operator token.
        Dialed => "dialed",
    }
}

attribute! {
    /// A kind of retained history unit that History Expiry removes, for
    /// `history.unit.kind`.
    HistoryUnitKind {
        /// A Task with its attempts, feedback and associated Runs.
        TaskGroup => "task_group",
        /// A Run with no Task association.
        StandaloneRun => "standalone_run",
    }
}
