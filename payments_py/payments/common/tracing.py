import uuid
import contextvars

_correlation_id_var: contextvars.ContextVar[str] = contextvars.ContextVar("correlation_id", default="")

def generate_correlation_id() -> str:
    cid = f"corr_{uuid.uuid4().hex[:12]}"
    _correlation_id_var.set(cid)
    return cid

def get_correlation_id() -> str:
    return _correlation_id_var.get() or "corr_default"
