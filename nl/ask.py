"""Core NL ask flow: resolve → MetricQuery → compile → optional execute."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable

from nl.model import SemanticModel, load_model
from nl.resolve import MetricQuery, resolve_question
from nl import sql_fallback


CompileFn = Callable[..., str]
ExecuteFn = Callable[..., list[dict[str, Any]] | None]


@dataclass
class AskResult:
    """Answer metadata for a natural-language metric ask."""

    question: str
    query: MetricQuery
    sql: str
    metrics: list[str]
    group_by: list[str]
    filters: list[dict[str, Any]]
    compiler: str
    model_name: str
    model_path: str
    rows: list[dict[str, Any]] | None = None
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "question": self.question,
            "metrics": self.metrics,
            "group_by": self.group_by,
            "filters": self.filters,
            "query": self.query.to_dict(),
            "sql": self.sql,
            "compiler": self.compiler,
            "model_name": self.model_name,
            "model_path": self.model_path,
            "rows": self.rows,
            "notes": self.notes,
        }


def _get_compiler() -> tuple[CompileFn, str]:
    """Prefer Phase 2 runtime.compile; fall back to local stub."""
    try:
        from runtime.compile import compile_query as runtime_compile  # type: ignore

        def _compile(query: MetricQuery, model: SemanticModel, *, dialect: str = "athena") -> str:
            # Phase 2 may accept a dataclass, dict, or model object — try friendly shapes.
            try:
                return runtime_compile(query, model, dialect=dialect)
            except TypeError:
                try:
                    return runtime_compile(query.to_dict(), model.raw, dialect=dialect)
                except TypeError:
                    return runtime_compile(
                        metrics=query.metrics,
                        group_by=query.group_by,
                        filters=[f.to_dict() for f in query.filters],
                        model=model.path,
                        dialect=dialect,
                    )

        return _compile, "runtime.compile"
    except ImportError:
        return sql_fallback.compile_query, "nl.sql_fallback"


def ask(
    question: str,
    *,
    model: str | SemanticModel | None = None,
    model_path: str | None = None,
    dialect: str = "athena",
    execute: bool = False,
    executor: ExecuteFn | None = None,
) -> AskResult:
    """Parse/resolve a question into governed metrics, compile SQL, optionally execute.

    Never issues free-form SQL against bronze_*; compilation uses semantic dataset
    sources only (via Phase 2 runtime or ``nl.sql_fallback``).
    """
    sem = model if isinstance(model, SemanticModel) else load_model(model or model_path)
    query = resolve_question(question, sem)
    compile_fn, compiler_name = _get_compiler()
    sql = compile_fn(query, sem, dialect=dialect)

    notes: list[str] = []
    if compiler_name == "nl.sql_fallback":
        notes.append(
            "Phase 2 runtime.compile not importable; used nl.sql_fallback "
            "(single-dataset demo SQL)."
        )

    rows: list[dict[str, Any]] | None = None
    if execute:
        if executor is not None:
            rows = executor(sql, dialect=dialect)
        else:
            try:
                from runtime.execute import execute_sql  # type: ignore

                rows = execute_sql(sql, dialect=dialect)
            except ImportError:
                notes.append("execute requested but runtime.execute is unavailable; rows omitted.")
            except Exception as exc:  # pragma: no cover - engine/credential failures
                notes.append(f"execution failed: {exc}")

    return AskResult(
        question=question,
        query=query,
        sql=sql,
        metrics=list(query.metrics),
        group_by=list(query.group_by),
        filters=[f.to_dict() for f in query.filters],
        compiler=compiler_name,
        model_name=sem.name,
        model_path=str(sem.path),
        rows=rows,
        notes=notes,
    )
