from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    TimestampType,
)

from pipelines.common.schema import TRANSACTIONS_SCHEMA


def test_transactions_schema_matches_source_column_order_and_types():
    expected = [
        ("txid", StringType),
        ("hash", StringType),
        ("version", LongType),
        ("size", LongType),
        ("block_hash", StringType),
        ("block_number", LongType),
        ("index", LongType),
        ("virtual_size", LongType),
        ("lock_time", LongType),
        ("input_count", LongType),
        ("output_count", LongType),
        ("is_coinbase", BooleanType),
        ("output_value", DoubleType),
        ("outputs", ArrayType),
        ("block_timestamp", TimestampType),
        ("date", StringType),
        ("last_modified", TimestampType),
        ("fee", DoubleType),
        ("input_value", DoubleType),
        ("inputs", ArrayType),
    ]

    actual = [(field.name, type(field.dataType)) for field in TRANSACTIONS_SCHEMA]

    assert actual == expected


def test_nested_schemas_match_source_struct_fields():
    outputs = TRANSACTIONS_SCHEMA["outputs"].dataType
    inputs = TRANSACTIONS_SCHEMA["inputs"].dataType

    assert [
        (field.name, type(field.dataType))
        for field in outputs.elementType
    ] == [
        ("address", StringType),
        ("index", LongType),
        ("required_signatures", LongType),
        ("script_asm", StringType),
        ("script_hex", StringType),
        ("type", StringType),
        ("value", DoubleType),
    ]
    assert [
        (field.name, type(field.dataType))
        for field in inputs.elementType
    ] == [
        ("address", StringType),
        ("index", LongType),
        ("required_signatures", LongType),
        ("script_asm", StringType),
        ("script_hex", StringType),
        ("sequence", LongType),
        ("spent_output_index", LongType),
        ("spent_transaction_hash", StringType),
        ("txinwitness", ArrayType),
        ("type", StringType),
        ("value", DoubleType),
    ]
    assert isinstance(
        inputs.elementType["txinwitness"].dataType,
        ArrayType,
    )
    assert isinstance(
        inputs.elementType["txinwitness"].dataType.elementType,
        StringType,
    )
    assert outputs.containsNull
    assert inputs.containsNull
    assert inputs.elementType["txinwitness"].dataType.containsNull


def test_source_schema_preserves_nullable_fields():
    assert all(field.nullable for field in TRANSACTIONS_SCHEMA)
    assert all(
        field.nullable
        for field in TRANSACTIONS_SCHEMA["outputs"].dataType.elementType
    )
    assert all(
        field.nullable
        for field in TRANSACTIONS_SCHEMA["inputs"].dataType.elementType
    )
