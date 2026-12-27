use polars::prelude::*;

pub const EXPLODE_OPTIONS: ExplodeOptions = ExplodeOptions {
    // Explodir uma lista vazia gera `null`.
    empty_as_null: true,
    // Explodir um `null` gera `null`.
    keep_nulls: true,
};

/// Argumentos únicos de união (`concat`) das linhas acrescentadas à consolidação.
pub fn argumentos_de_uniao() -> UnionArgs {
    UnionArgs {
        parallel: true,
        rechunk: true,
        to_supertypes: true,
        diagonal: false,
        from_partitioned_ds: false,
        maintain_order: true,
        strict: true,
    }
}

/**
Indica que a Series de saída terá o mesmo tipo do campo de entrada.


Equivale a `GetOutput::same_type()`.


*/
pub fn get_output_same_type(_: &Schema, field: &Field) -> PolarsResult<Field> {
    Ok(field.clone())
}

pub fn get_output_as_int32_fields(_: &Schema, field: &[Field]) -> PolarsResult<Field> {
    Ok(Field::new(field[0].name().clone(), DataType::Int32))
}

pub fn get_output_as_float64(_: &Schema, field: &Field) -> PolarsResult<Field> {
    Ok(Field::new(field.name().clone(), DataType::Float64))
}

pub fn get_output_as_string(_: &Schema, field: &Field) -> PolarsResult<Field> {
    Ok(Field::new(field.name().clone(), DataType::String))
}

pub fn get_output_as_boolean(_: &Schema, field: &Field) -> PolarsResult<Field> {
    Ok(Field::new(field.name().clone(), DataType::Boolean))
}

pub fn get_output_as_date(_: &Schema, field: &Field) -> PolarsResult<Field> {
    Ok(Field::new(field.name().clone(), DataType::Date))
}
