from shared.customtypes import Error, ValueProcessingError
from shared.validation import with_prefix


class TestValueProcessingErrorConstruction:
    """Unit tests for ValueProcessingError construction."""

    def test_construction(self):
        """Name and cause are stored as given."""
        cause = Error(message="boom")
        err = ValueProcessingError(name="projection", cause=cause)
        assert err.name == "projection"
        assert err.cause is cause

    def test_cause_may_be_error_subclass(self):
        """A structured cause (e.g. ProjectionError) is preserved as-is."""
        class SubError(Error):
            pass

        cause = SubError(message="sub boom")
        err = ValueProcessingError(name="projection", cause=cause)
        assert isinstance(err.cause, SubError)
        assert err.cause.message == "sub boom"


class TestValueProcessingErrorWithPrefix:
    """Unit tests for ValueProcessingError.with_prefix."""

    def test_dot_join(self):
        """Prefix and name are joined with a dot."""
        err = ValueProcessingError("projection", Error("boom"))
        prefixed = err.with_prefix("input_data[0]")
        assert prefixed.name == "input_data[0].projection"

    def test_cause_preserved(self):
        """The cause is preserved unchanged in the new instance."""
        cause = Error("boom")
        err = ValueProcessingError("projection", cause)
        prefixed = err.with_prefix("input_data[0]")
        assert prefixed.cause is cause

    def test_frozen_returns_new_instance(self):
        """with_prefix returns a new instance; the original is unmodified."""
        err = ValueProcessingError("projection", Error("boom"))
        prefixed = err.with_prefix("input_data[0]")
        assert prefixed is not err
        assert err.name == "projection"


class TestValueProcessingErrorEquality:
    """Equality and hashability of frozen instances."""

    def test_equality(self):
        """Equal name and cause produce equal instances."""
        a = ValueProcessingError("projection", Error("boom"))
        b = ValueProcessingError("projection", Error("boom"))
        assert a == b

    def test_inequality_on_name(self):
        """Different names produce unequal instances."""
        a = ValueProcessingError("projection", Error("boom"))
        b = ValueProcessingError("other", Error("boom"))
        assert a != b

    def test_hashable(self):
        """Frozen dataclass with Error cause is hashable."""
        err = ValueProcessingError("projection", Error("boom"))
        assert hash(err) == hash(ValueProcessingError("projection", Error("boom")))
