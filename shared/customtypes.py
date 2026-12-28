from dataclasses import dataclass
from typing import Any, TypeVar

from .utils.crockfordid import CrockfordId

@dataclass(frozen=True)
class Error:
    message: str

    @classmethod
    def from_exception(cls, exception: Exception):
        return cls(message = str(exception))
    
    @classmethod
    def from_error(cls, error):
        return cls(message=str(error))

@dataclass(frozen=True)
class ValueProcessingError:
    """
    Processing error indicating that a field value failed during processing
    (not validation), carrying the input value, the operation attempted, and a
    structured cause instead of a baked string.

    The `name` attribute uses dotted/indexed path notation (same convention as
    the ValueErr variants in shared/validation.py), e.g. "projection" or
    "input_data[0].projection". The `value` is the input being processed (the
    "what"), the `operation` is the operation attempted on it (the "how", e.g.
    a JMESPath expression), and the `cause` preserves the originating Error
    object for debugging and error reporting (the "why").

    This is a processing error, NOT a validation error: it stays out of the
    ValueErr union, `format_value_errors`, and the module-level `with_prefix`
    annotation in shared/validation.py. Those keep their narrow signatures;
    `with_prefix` works with this type via duck typing (`err.with_prefix`).

    Use `with_prefix(prefix)` to prepend a prefix to the field name, joining
    with a dot separator (same convention as the ValueErr variants).

    Immutability:
        - Instances are frozen (immutable). `with_prefix` returns a new instance.
        - Safe to share across validation/processing contexts.

    Examples:
        >>> err = ValueProcessingError("projection", {"id": "1"}, "user.id", Error("boom"))
        >>> err.with_prefix("input_data[0]")
        ValueProcessingError(name='input_data[0].projection', value={'id': '1'}, operation='user.id', cause=Error(message='boom'))
    """

    name: str
    value: Any
    operation: str
    cause: Error

    def with_prefix(self, prefix: str) -> 'ValueProcessingError':
        """
        Prepend a prefix to this error's field name, joined by a dot.

        The `value`, `operation`, and `cause` are preserved unchanged in the
        new instance.

        Returns:
            A new ValueProcessingError with name formatted as
            "{prefix}.{self.name}" and the same `value`, `operation`, and
            `cause` as the original.
        """
        return ValueProcessingError(
            name=f"{prefix}.{self.name}",
            value=self.value,
            operation=self.operation,
            cause=self.cause,
        )

def format_value_processing_errors(errors: tuple[ValueProcessingError, ...]) -> str:
    """
    Format a tuple of typed value processing errors into a human-readable string.

    Converts type-safe ValueProcessingError instances into the standard string
    representation expected by the pipeline core (CompletedWith.Error).

    Canonical format:
    "'{name}' processing failed: {cause.message} (value: {value!r}, operation: {operation})".
    The cause's `message` attribute is read directly (not its repr), so no
    nested repr appears even when the cause is an Error subclass such as
    ProjectionError. The `value` is rendered with repr; the `operation` as-is.

    Args:
        errors: Tuple of ValueProcessingError instances to format.

    Returns:
        Comma-separated string of formatted error messages.

    Examples:
        >>> format_value_processing_errors((ValueProcessingError("projection", {"id": "1"}, "user.id", Error("boom")),))
        "'projection' processing failed: boom (value: {'id': '1'}, operation: user.id)"
    """

    def _format_single_processing_error(err: ValueProcessingError) -> str:
        return (
            f"'{err.name}' processing failed: {err.cause.message}"
            f" (value: {err.value!r}, operation: {err.operation})"
        )

    return ", ".join(_format_single_processing_error(e) for e in errors)

class IdValue(str):
    _length: int = 8
    def __new__(cls, value):
        instance = super().__new__(cls, value)
        return instance
    
    def to_value_with_checksum(self):
        return CrockfordId(self).get_value_with_checksum()
    
    @classmethod
    def new_id(cls):
        crockford_id = CrockfordId.new_id(cls._length)
        return cls(crockford_id)
    
    @classmethod
    def from_value_with_checksum(cls, value_with_checksum: str):
        opt_crockford_id = CrockfordId.from_value_with_checksum(value_with_checksum, cls._length)
        match opt_crockford_id:
            case None:
                return None
            case crockford_id:
                return cls(crockford_id)
    
    @classmethod
    def from_value(cls, value: str):
        opt_crockford_id = CrockfordId.from_value(value, cls._length)
        match opt_crockford_id:
            case None:
                return None
            case crockford_id:
                return cls(crockford_id)

class TaskIdValue(IdValue):
    '''Task id'''
    _length: int = 3

class RunIdValue(IdValue):
    '''Run id'''

class DefinitionIdValue(IdValue):
    '''Definition id'''

class StepIdValue(IdValue):
    '''Step id'''

class ScheduleIdValue(IdValue):
    '''Schedule id'''

IdVal = TypeVar("IdVal", bound=IdValue)

class Metadata(dict):
    '''Metadata'''
    def set(self, key: str, value: Any):
        self[key] = value
    
    def set_id(self, key: str, id: IdValue):
        self.set(key, id.to_value_with_checksum())
    
    def set_task_id(self, task_id: TaskIdValue):
        self.set_id("task_id", task_id)
    
    def set_definition_id(self, definition_id: DefinitionIdValue):
        self.set_id("definition_id", definition_id)
    
    def clone(self):
        return Metadata(self)
    
    def to_dict(self):
        return self.copy()
    
    def set_from(self, value: str):
        self.set("from", value)
    
    def get_from(self) -> str | None:
        return self.get("from", None)
    
    def get_task_id(self) -> TaskIdValue | None:
        return TaskIdValue.from_value_with_checksum(self.get("task_id", ""))
    
    def get_definition_id(self) -> DefinitionIdValue | None:
        return DefinitionIdValue.from_value_with_checksum(self.get("definition_id", ""))
    
    def get_id(self, key: str, id_type: type[IdVal]):
        return id_type.from_value_with_checksum(self.get(key, ""))