use super::*;
use crate::{EXPLODE_OPTIONS, configure_the_environment, get_output_as_boolean};

// cargo test -- --help
// cargo test -- --nocapture
// cargo test -- --show-output

#[test]
/// Ver polars-0.33.2/tests/it/lazy/explodes.rs
///
/// cargo test -- --show-output test_explode_row_numbers
fn test_explode_row_numbers() -> PolarsResult<()> {
    configure_the_environment();

    let df_init = df![
        "text" => [
            "one two three four",
            "uno dos tres cuatro",
            "um dois três quatro",
        ]
    ]?;

    println!("df_init: {df_init}\n");

    let df = df_init
        .lazy()
        .select([col("text").str().split(lit(" ")).alias("tokens")])
        .with_row_index("row_nr", None)
        .explode(cols(["tokens"]), EXPLODE_OPTIONS)
        .select([col("row_nr"), col("tokens")])
        .collect()?;

    println!("df: {df}\n");

    assert_eq!(df.shape(), (12, 2));
    Ok(())
}

#[test]
/// Ver polars-0.33.2/tests/it/lazy/explodes.rs
///
/// cargo test -- --show-output duplicar_linhas_do_dataframe
fn duplicar_linhas_do_dataframe() -> JoinResult<()> {
    configure_the_environment();

    let dataframe01: DataFrame = df! [
        "Código" => [108, 201, 308, 201, 101],
        "Registro" => ["CTe", "cte", "xx", "NFe", "NotaFiscal"],
        "Descrição CFOP" => ["Anula", "amostra", "brinde", "Anula", "anulação"],
    ]?;

    println!("dataframe01: {dataframe01}\n");

    let filtro_codigo: Expr = col("Código").floor_div(lit(100)).eq(lit(2));

    let lazyframe: LazyFrame = dataframe01
        .lazy()
        .with_column(
            when(filtro_codigo)
                .then(lit(9))
                .otherwise(col("Código"))
                .alias("Código Div"),
        )
        // repete cada linha do DataFrame um número de vezes
        .select(&[all().as_expr().repeat_by(lit(2)).explode(EXPLODE_OPTIONS)])
        //.explode([col("contador")]);
        // contador de linhas
        .with_row_index("contador", Some(1u32));

    println!("lazyframe: {}\n", lazyframe.clone().collect()?);

    let lazyframe: LazyFrame = lazyframe.with_columns([when(col("contador").map(
        move |col| {
            Ok(col
                .u32()?
                .iter()
                .map(|opt_u32: Option<u32>| opt_u32.map(|value| value % 2 == 0))
                .collect::<BooleanChunked>()
                .into_column())
        },
        // GetOutput::from_type(DataType::Boolean),
        get_output_as_boolean,
    ))
    .then(lit("nº par").alias("Registro"))
    .otherwise(col("Registro"))]);

    let dataframe02: DataFrame = lazyframe.collect()?;

    println!("dataframe02: {dataframe02}\n");

    // Obtém as colunas do DataFrame
    let natureza: &Column = dataframe02.column("Registro")?;

    let col: Column = Column::new(
        "Registro".into(),
        &[
            "CTe",
            "nº par",
            "cte",
            "nº par",
            "xx",
            "nº par",
            "NFe",
            "nº par",
            "NotaFiscal",
            "nº par",
        ],
    );

    assert_eq!(natureza, &col);

    Ok(())
}

#[test]
/// Fonte: polars-core-0.30.0/src/frame/mod.rs
///
/// cargo test -- --show-output test_slice_args
fn test_slice_args() -> PolarsResult<()> {
    configure_the_environment();

    let groups: StringChunked = std::iter::repeat_n("a", 10)
        .chain(std::iter::repeat_n("b", 20))
        .collect();

    let dataframe01: DataFrame = df![
        "groups" => groups.into_series(),
        "vals" => 0i32..30
    ]?;

    println!("dataframe01: {dataframe01}\n");

    let dataframe02: DataFrame = dataframe01
        .lazy()
        .group_by_stable([col("groups")])
        // pub fn slice<E, F>(self, offset: E, length: F) -> Expr
        // a_length = 10 * 0.2 = 2
        // b_length = 20 * 0.2 = 4
        .agg([col("vals").slice(lit(2), (len() * lit(2)) / lit(10))])
        .collect()?;

    println!("dataframe02: {dataframe02}\n");

    let out = dataframe02.column("vals")?.explode(EXPLODE_OPTIONS)?;
    let out = out.i32().unwrap();
    assert_eq!(
        out.into_no_null_iter().collect::<Vec<_>>(),
        &[2, 3, 12, 13, 14, 15]
    );

    Ok(())
}

#[test]
/// Ver polars-lazy-version/src/tests/streaming.rs
///
/// Ver polars-lazy-version/src/tests/queries.rs
///
/// cargo test -- --show-output test_sort_by
fn test_sort_by() -> PolarsResult<()> {
    let df: DataFrame = df![
        "a" => [1, 2, 3, 4, 5],
        "b" => [1, 1, 1, 2, 2],
        "c" => [2, 3, 1, 2, 1],
    ]?;

    println!("dataframe01: {df}\n");

    // evaluate
    let out: DataFrame = df
        .lazy()
        .sort_by_exprs(
            vec![
                col("b"),
                col("c"),
                // col("a"), // "b" e "c" determina a ordem de "a".
            ],
            SortMultipleOptions::default()
                .with_maintain_order(true)
                .with_multithreaded(true)
                .with_order_descending(false)
                .with_nulls_last(false),
        )
        .collect()?;

    println!("dataframe02: {out}\n");

    assert_eq!(
        out,
        df!(
            "a" => [3, 1, 2, 5, 4],
            "b" => [1, 1, 1, 2, 2],
            "c" => [1, 2, 3, 1, 2],
        )?
    );

    Ok(())
}

#[test]
/// operadores: neq, eq, gt, gteq, lt, lteq
///
/// cargo test -- --show-output null_in_conditional
fn null_in_conditional() -> PolarsResult<()> {
    let df01: DataFrame = df![
        "Category" => ["Food", "Clothes", "Unknown", "Gender", "Unknown", "Gender"],
        "Code"     => [10, 20, 30, 25, 3, 75],
        "Anular"   => [15, 25, 35, 23, 7, 77],
    ]?;

    println!("dataframe01: {df01}\n");

    /*
    dataframe01: shape: (6, 3)
    ┌──────────┬──────┬────────┐
    │ Category ┆ Code ┆ Anular │
    │ ---      ┆ ---  ┆ ---    │
    │ str      ┆ i32  ┆ i32    │
    ╞══════════╪══════╪════════╡
    │ Food     ┆ 10   ┆ 15     │
    │ Clothes  ┆ 20   ┆ 25     │
    │ Unknown  ┆ 30   ┆ 35     │
    │ Gender   ┆ 25   ┆ 23     │
    │ Unknown  ┆ 3    ┆ 7      │
    │ Gender   ┆ 75   ┆ 77     │
    └──────────┴──────┴────────┘
    */

    let condition: Expr = col("Category").eq(lit("Unknown"));

    // atendida a condição, anula todos os valores da linha
    let df02: DataFrame = df01
        .lazy()
        .with_columns([
            when(condition)
                .then(lit(NULL))
                .otherwise(all())
                .name()
                .keep(), // .keep_name()
        ])
        .collect()?;

    println!("dataframe02: {df02}\n");

    /*
    dataframe02: shape: (6, 3)
    ┌──────────┬──────┬────────┐
    │ Category ┆ Code ┆ Anular │
    │ ---      ┆ ---  ┆ ---    │
    │ str      ┆ i32  ┆ i32    │
    ╞══════════╪══════╪════════╡
    │ Food     ┆ 10   ┆ 15     │
    │ Clothes  ┆ 20   ┆ 25     │
    │ null     ┆ null ┆ null   │
    │ Gender   ┆ 25   ┆ 23     │
    │ null     ┆ null ┆ null   │
    │ Gender   ┆ 75   ┆ 77     │
    └──────────┴──────┴────────┘
    */

    let df03: DataFrame = df02
        .clone()
        .lazy()
        .group_by([col("Category")])
        .agg([col("Code").sum(), col("Anular").sum()])
        .collect()?;

    println!("dataframe03: {df03}\n");

    /*
    dataframe03: shape: (4, 3)
    ┌──────────┬──────┬────────┐
    │ Category ┆ Code ┆ Anular │
    │ ---      ┆ ---  ┆ ---    │
    │ str      ┆ i32  ┆ i32    │
    ╞══════════╪══════╪════════╡
    │ Clothes  ┆ 20   ┆ 25     │
    │ Gender   ┆ 100  ┆ 100    │
    │ null     ┆ 0    ┆ 0      │
    │ Food     ┆ 10   ┆ 15     │
    └──────────┴──────┴────────┘
    */

    let df04: DataFrame = df03
        .clone()
        .lazy()
        .filter(col("Category").is_not_null())
        .sort(["Anular"], Default::default())
        .collect()?;

    println!("dataframe04: {df04}\n");

    /*
    dataframe04: shape: (3, 3)
    ┌──────────┬──────┬────────┐
    │ Category ┆ Code ┆ Anular │
    │ ---      ┆ ---  ┆ ---    │
    │ str      ┆ i32  ┆ i32    │
    ╞══════════╪══════╪════════╡
    │ Food     ┆ 10   ┆ 15     │
    │ Clothes  ┆ 20   ┆ 25     │
    │ Gender   ┆ 100  ┆ 100    │
    └──────────┴──────┴────────┘
    */

    // Obtém as colunas do DataFrame
    let anular: &Column = df04.column("Anular")?;

    let col = Column::new("Anular".into(), [Some(15), Some(25), Some(100)]);

    assert_eq!(anular, &col);

    Ok(())
}

#[test]
/// `cargo test -- --show-output split_string_by_index`
fn split_string_by_index() {
    let cnpj = "ඞ12.グ345.678/0009-2/3";

    let result = match cnpj.find('/') {
        Some(index) => &cnpj[..index],
        None => cnpj,
    };

    let valid = "ඞ12.グ345.678";

    println!("cnpj: {cnpj}");
    println!("result: {result}");

    assert_eq!(valid, result);
}

#[test]
/// `cargo test -- --show-output collect_values_into_vec`
fn collect_values_into_vec() -> Result<(), Box<dyn std::error::Error>> {
    // https://stackoverflow.com/questions/71376935/how-to-get-a-vec-from-polars-series-or-chunkedarray

    let series = Series::new("a".into(), 0..10i32);
    println!("series: {series}");

    let vec_opt_i32: Vec<Option<i32>> = series.i32()?.iter().collect();
    println!("vec_opt_i32: {vec_opt_i32:?}");

    // sem valores ausentes, caberia usar into_no_null_iter()
    //let vec_i32: Vec<i32> = s.i32()?.into_no_null_iter().collect();

    assert_eq!(vec_opt_i32[9], Some(9));

    Ok(())
}
