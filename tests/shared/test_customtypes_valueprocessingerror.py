from dataclasses import dataclass

from shared.customtypes import Error, ValueProcessingError, format_value_processing_errors


@dataclass(frozen=True)
class ProjectionError(Error):
    """Mirror of customactions' ProjectionError: an Error subclass with no extra fields."""
    pass


class TestValueProcessingErrorConstruction:
    """Unit tests for ValueProcessingError construction."""

    def test_construction(self):
        """Name, value, operation, and cause are stored as given."""
        cause = Error(message="boom")
        err = ValueProcessingError(name="projection", value={"id": "1"}, operation="user.id", cause=cause)
        assert err.name == "projection"
        assert err.value == {"id": "1"}
        assert err.operation == "user.id"
        assert err.cause is cause

    def test_cause_may_be_error_subclass(self):
        """A structured cause (e.g. ProjectionError) is preserved as-is."""
        class SubError(Error):
            pass

        cause = SubError(message="sub boom")
        err = ValueProcessingError(name="projection", value=None, operation="user.id", cause=cause)
        assert isinstance(err.cause, SubError)
        assert err.cause.message == "sub boom"


class TestValueProcessingErrorWithPrefix:
    """Unit tests for ValueProcessingError.with_prefix."""

    def test_dot_join(self):
        """Prefix and name are joined with a dot."""
        err = ValueProcessingError("projection", {"id": "1"}, "user.id", Error("boom"))
        prefixed = err.with_prefix("input_data[0]")
        assert prefixed.name == "input_data[0].projection"

    def test_value_operation_cause_preserved(self):
        """The value, operation, and cause are preserved unchanged in the new instance."""
        cause = Error("boom")
        err = ValueProcessingError("projection", {"id": "1"}, "user.id", cause)
        prefixed = err.with_prefix("input_data[0]")
        assert prefixed.value == {"id": "1"}
        assert prefixed.operation == "user.id"
        assert prefixed.cause is cause

    def test_frozen_returns_new_instance(self):
        """with_prefix returns a new instance; the original is unmodified."""
        err = ValueProcessingError("projection", {"id": "1"}, "user.id", Error("boom"))
        prefixed = err.with_prefix("input_data[0]")
        assert prefixed is not err
        assert err.name == "projection"


class TestFormatValueProcessingErrors:
    """Unit tests for the module-level format_value_processing_errors formatter."""

    def test_exact_output(self):
        """Output is pinned exactly: "'{name}' processing failed: {cause.message} (value: {value!r}, operation: {operation})"."""
        err = ValueProcessingError("projection", {"id": "1"}, "user.id", Error("boom"))
        assert format_value_processing_errors((err,)) == (
            "'projection' processing failed: boom (value: {'id': '1'}, operation: user.id)"
        )

    def test_prefixed_name(self):
        """A prefixed name is rendered as-is inside the quotes."""
        err = ValueProcessingError("input_data[0].projection", {"id": "1"}, "user.id", Error("field missing"))
        assert format_value_processing_errors((err,)) == (
            "'input_data[0].projection' processing failed: field missing (value: {'id': '1'}, operation: user.id)"
        )

    def test_projection_error_cause_reads_message_not_repr(self):
        """An Error-subclass cause (ProjectionError) renders its message, not its repr."""
        err = ValueProcessingError("projection", {"id": "1"}, "user.id", ProjectionError("projection returned None"))
        assert format_value_processing_errors((err,)) == (
            "'projection' processing failed: projection returned None (value: {'id': '1'}, operation: user.id)"
        )
        assert "ProjectionError(" not in format_value_processing_errors((err,))


class TestValueProcessingErrorEquality:
    """Equality and hashability of frozen instances."""

    def test_equality(self):
        """Equal name, value, operation, and cause produce equal instances."""
        a = ValueProcessingError("projection", {"id": "1"}, "user.id", Error("boom"))
        b = ValueProcessingError("projection", {"id": "1"}, "user.id", Error("boom"))
        assert a == b

    def test_inequality_on_name(self):
        """Different names produce unequal instances."""
        a = ValueProcessingError("projection", {"id": "1"}, "user.id", Error("boom"))
        b = ValueProcessingError("other", {"id": "1"}, "user.id", Error("boom"))
        assert a != b

    def test_inequality_on_operation(self):
        """Different operations produce unequal instances."""
        a = ValueProcessingError("projection", {"id": "1"}, "user.id", Error("boom"))
        b = ValueProcessingError("projection", {"id": "1"}, "user.name", Error("boom"))
        assert a != b

    def test_hashable(self):
        """Frozen dataclass is hashable when its fields are (value type permitting, as in the ValueErr family)."""
        err = ValueProcessingError("projection", "some-value", "user.id", Error("boom"))
        assert hash(err) == hash(ValueProcessingError("projection", "some-value", "user.id", Error("boom")))