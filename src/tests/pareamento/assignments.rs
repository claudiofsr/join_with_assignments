use super::*;
use crate::{
    ExprExtension, LazyFrameExtension, Side, apply_custom_schema_rules, configure_the_environment,
};
use std::{collections::HashMap, env, path::PathBuf};

// cargo test -- --help
// cargo test -- --nocapture
// cargo test -- --show-output

#[test]
/// `cargo test -- --show-output get_number_of_rows`
fn get_number_of_rows() -> JoinResult<()> {
    configure_the_environment();

    let dataframe_01: DataFrame = df!(
        "strings" => &["aa", "bb", "cc", "dd", "ee","ff"],
        "float64"  => [23.654, 0.319, 10.0049, 89.01999, -3.41501, 52.0766],
        "options"  => [Some(28), Some(300), None, Some(2), Some(-30), None],
    )?;

    println!("original: {dataframe_01}\n");

    let dataframe_02: DataFrame = dataframe_01
        .lazy()
        .with_row_index("count lines", Some(1u32))
        .collect()?;

    println!("with new column: {dataframe_02}\n");

    let new_col: Vec<u32> = dataframe_02
        .column("count lines")?
        .u32()?
        .iter()
        .map(|opt_u32| opt_u32.unwrap())
        .collect();

    println!("new_col: {new_col:?}");

    Ok(())
}

#[test]
/**
`cargo test -- --show-output concat_str_with_nulls`

<https://github.com/pola-rs/polars/issues/8750>

Parâmetro ignore_nulls em concat_str (Polars #13877).

geany polars-plan-0.37.0/src/dsl/functions/concat.rs&
*/
fn concat_str_with_nulls() -> JoinResult<()> {
    configure_the_environment();

    let dataframe_01: DataFrame = df!(
        "str_1" => [Some("Food"), None, Some("April"),  None],
        "str_2" => [Some("Trick"), Some("Or"), Some("Treat"),  None],
        "str_3" => [None::<&str>, None, None,  None],
        "str_4" => [Some("aa"), Some("bb"), Some("cc"),  None],
    )?;

    println!("dataframe_01: {dataframe_01}\n");

    let mensagem_ignore_nulls_true: Expr = concat_str(
        [col("str_1"), col("str_2"), col("str_3"), col("str_4")],
        "*",
        true,
    );

    // É preciso acrescentar .fill_null(lit(""))
    let mensagem_ignore_nulls_false: Expr = concat_str(
        [
            col("str_1").fill_null(lit("")),
            col("str_2").fill_null(lit("")),
            col("str_3").fill_null(lit("")),
            col("str_4").fill_null(lit("")),
        ],
        "*",
        false,
    );

    let dataframe_02: DataFrame = dataframe_01
        .lazy()
        .with_columns([
            mensagem_ignore_nulls_true.alias("concat ignore_nulls_true"),
            mensagem_ignore_nulls_false.alias("concat ignore_nulls_false"),
        ])
        .collect()?;

    println!("dataframe02: {dataframe_02}\n");

    let col_a = Column::new(
        "concat ignore_nulls_true".into(),
        &["Food*Trick*aa", "Or*bb", "April*Treat*cc", ""],
    );
    let col_b = Column::new(
        "concat ignore_nulls_false".into(),
        &["Food*Trick**aa", "*Or**bb", "April*Treat**cc", "***"],
    );

    assert_eq!(dataframe_02.column("concat ignore_nulls_true")?, &col_a);
    assert_eq!(dataframe_02.column("concat ignore_nulls_false")?, &col_b);

    /*
    Saída:

    dataframe_01: shape: (4, 4)
    ╭───────┬───────┬───────┬───────╮
    │ str_1 ┆ str_2 ┆ str_3 ┆ str_4 │
    │ ---   ┆ ---   ┆ ---   ┆ ---   │
    │ str   ┆ str   ┆ str   ┆ str   │
    ╞═══════╪═══════╪═══════╪═══════╡
    │ Food  ┆ Trick ┆ null  ┆ aa    │
    │ null  ┆ Or    ┆ null  ┆ bb    │
    │ April ┆ Treat ┆ null  ┆ cc    │
    │ null  ┆ null  ┆ null  ┆ null  │
    ╰───────┴───────┴───────┴───────╯

    dataframe02: shape: (4, 6)
    ╭───────┬───────┬───────┬───────┬──────────────────────────┬───────────────────────────╮
    │ str_1 ┆ str_2 ┆ str_3 ┆ str_4 ┆ concat ignore_nulls_true ┆ concat ignore_nulls_false │
    │ ---   ┆ ---   ┆ ---   ┆ ---   ┆ ---                      ┆ ---                       │
    │ str   ┆ str   ┆ str   ┆ str   ┆ str                      ┆ str                       │
    ╞═══════╪═══════╪═══════╪═══════╪══════════════════════════╪═══════════════════════════╡
    │ Food  ┆ Trick ┆ null  ┆ aa    ┆ Food*Trick*aa            ┆ Food*Trick**aa            │
    │ null  ┆ Or    ┆ null  ┆ bb    ┆ Or*bb                    ┆ *Or**bb                   │
    │ April ┆ Treat ┆ null  ┆ cc    ┆ April*Treat*cc           ┆ April*Treat**cc           │
    │ null  ┆ null  ┆ null  ┆ null  ┆                          ┆ ***                       │
    ╰───────┴───────┴───────┴───────┴──────────────────────────┴───────────────────────────╯
    */

    Ok(())
}

#[test]
/// `cargo test -- --show-output filter_even_numbers`
///
/// Add argument to pl.concat_str() to treat Null as empty string
///
/// <https://github.com/pola-rs/polars/issues/3534>
///
/// <https://github.com/pola-rs/polars/issues/8750>
fn filter_even_numbers() -> JoinResult<()> {
    configure_the_environment();

    // Nomes das colunas
    let glosar: &str = coluna(Middle, "glosar");
    let verificacao: &str = coluna(Middle, "verificacao");
    let valor_bc: &str = coluna(Left, "valor_bc");

    let dataframe01: DataFrame = df!(
        "integers" => &[1, 2, 3, 4, 5],
        valor_bc   => [23.654, 0.319, 10.0049, 89.01999, -3.41501],
        "options"  => [Some(28), Some(300), None, Some(2), Some(-30)],
    )?;

    println!("dataframe01: {dataframe01}\n");

    let lazyframe: LazyFrame = dataframe01.lazy().with_columns([
        lit(NULL).alias(verificacao).cast(DataType::String),
        lit(NULL).alias(glosar).cast(DataType::String),
    ]);

    println!("dataframe02: {}\n", lazyframe.clone().collect()?);

    // o operador módulo devolve o resto da divisão
    // `a % b = a - b * floor(a / b)`
    let modulo: Expr = col("integers") % lit(2);
    let situacao: Expr = modulo.eq(lit(0)); // número par

    let mensagem: Expr = concat_str(
        [
            col(glosar),
            lit("Situação 01:"),
            col("integers"),
            lit("is an even"),
            lit("number"),
            lit("&"),
        ],
        " ",
        true,
    );

    let lazyframe: LazyFrame = lazyframe
        .with_column(
            when(situacao)
                .then(mensagem)
                .otherwise(col(glosar))
                .alias(glosar),
        )
        .format_values();

    let dataframe03: DataFrame = lazyframe.collect()?;

    println!("dataframe03: {dataframe03}\n");

    let col = Column::new(
        glosar.into(),
        &[
            None,
            Some("Situação 01: 2 is an even number"),
            None,
            Some("Situação 01: 4 is an even number"),
            None,
        ],
    );

    assert_eq!(dataframe03.column(glosar)?, &col);

    Ok(())
}

// Como aplicar uma função a várias colunas de um DataFrame
// https://stackoverflow.com/questions/72372821/how-to-apply-a-function-to-multiple-columns-of-a-polars-dataframe-in-rust
// https://pola-rs.github.io/polars/polars_lazy/index.html

#[test]
/// `cargo test -- --show-output apply_a_function_to_multiple_columns`
fn apply_a_function_to_multiple_columns() -> JoinResult<()> {
    configure_the_environment();

    let dataframe01: DataFrame = df!(
        "integers"  => &[1, 2, 3, 4, 5, 6],
        "float64 A" => [23.654, 0.319, 10.0049, 89.01999, -3.41501, 52.0766],
        "options"   => [Some(28), Some(300), None, Some(2), Some(-30), None],
        "float64 B" => [9.9999, 0.399, 10.0061, 89.0105, -3.4331, 52.099999],
    )?;

    println!("dataframe01: {dataframe01}\n");

    // let selected: Vec<&str> = vec!["float64 A", "float64 B"];

    // Exemplo 1:
    // formata apenas as colunas float64
    // entrada: duas colunas; saída: duas colunas

    let lazyframe: LazyFrame = dataframe01.lazy().with_columns([
        //cols(selected)
        all().as_expr().round_expr(2),
    ]);

    let dataframe02: DataFrame = lazyframe.clone().collect()?;

    println!("dataframe02: {dataframe02}\n");

    let col_a = Column::new(
        "float64 A".into(),
        &[23.65, 0.32, 10.00, 89.02, -3.42, 52.08],
    );
    let col_b = Column::new("float64 B".into(), &[10.00, 0.4, 10.01, 89.01, -3.43, 52.1]);

    assert_eq!(dataframe02.column("float64 A")?, &col_a);
    assert_eq!(dataframe02.column("float64 B")?, &col_b);

    // Exemplo 2:
    // entrada 1: duas colunas; saída: uma nova coluna
    // entrada 2: uma coluna; saída: uma nova coluna

    let lazyframe: LazyFrame = lazyframe.with_columns([
        apuracao1("float64 A", "float64 B", "New Column 1"),
        apuracao2("float64 A", "New Column 2"),
        (col("integers") * lit(10) + col("options")).alias("New Column 3"),
    ]);

    println!("dataframe03: {}\n", lazyframe.collect()?);

    Ok(())
}

fn apuracao1(name_a: &str, name_b: &str, new: &str) -> Expr {
    (col(name_a) * col(name_b) / lit(100))
        //.over("some_group")
        .alias(new)
}

fn apuracao2(name_a: &str, new: &str) -> Expr {
    (lit(10) * col(name_a) - lit(2))
        //.over("some_group")
        .alias(new)
}

#[test]
/// `cargo test -- --show-output read_csv_file_v1`
fn read_csv_file_v1() -> JoinResult<()> {
    unsafe {
        env::set_var("POLARS_FMT_TABLE_ROUNDED_CORNERS", "1"); // cantos arredondados nas tabelas UTF8
        env::set_var("POLARS_FMT_MAX_COLS", "10"); // número máximo de colunas exibidas
        env::set_var("POLARS_FMT_MAX_ROWS", "10"); // número máximo de linhas exibidas
        env::set_var("POLARS_FMT_STR_LEN", "20"); // número máximo de caracteres por valor de texto
    }

    // wget https://raw.githubusercontent.com/claudiofsr/join_with_assignments/master/src/tests/csv_file01

    let delimiter = ';';
    let file_path = "src/tests/csv_file01";
    let path_buf = PathBuf::from(file_path);
    let value_p = "Value P";
    let pl_ref_path = PlRefPath::try_from_pathbuf(path_buf)?;

    // --- with_infer_schema_length --- //
    println!("\n### --- with_infer_schema_length --- ###\n");

    let result_lazyframe_a: PolarsResult<LazyFrame> = LazyCsvReader::new(pl_ref_path.clone())
        .with_try_parse_dates(true)
        .with_separator(delimiter as u8)
        .with_has_header(true)
        .with_ignore_errors(true)
        .with_missing_is_null(true)
        .with_infer_schema_length(Some(10))
        .finish();

    let df_a = result_lazyframe_a?.collect()?;
    println!("df_a: {df_a}\n");

    // Obtém as colunas do DataFrame
    let values_pa: &Column = df_a.column(value_p)?;

    // Obtém as colunas com into_iter()
    let vec_a: Vec<f64> = values_pa.f64()?.iter().flatten().collect();
    println!("values_pa: {vec_a:?}");

    // --- with_schema --- //
    println!("\n### --- with_schema --- ###\n");

    // O número e a ordem das colunas do Schema não precisam coincidir com o CSV.
    let column_dtypes: HashMap<&str, DataType> = HashMap::from([
        ("Value T", DataType::Float64),
        ("Dia da Emissão", DataType::String),
        ("Linhas NFE", DataType::UInt64),
        ("Alíquota", DataType::Float64),
        ("Descrição", DataType::String),
        ("Descrição B", DataType::String),
        ("Value P", DataType::Float64),
        ("Tributo", DataType::Float64),
        ("Número", DataType::Int64),
    ]);

    let options = StrptimeOptions {
        format: Some("%-d/%-m/%Y".into()),
        strict: false, // se verdadeiro, falha quando uma data não puder ser interpretada
        exact: true,   // exige que o texto inteiro seja a data
        cache: true,   // reaproveita as datas já convertidas
    };

    let cols_dtype: Arc<HashMap<&'static str, DataType>> = Arc::new(column_dtypes);

    let result_lazyframe_b: PolarsResult<LazyFrame> = LazyCsvReader::new(pl_ref_path)
        .with_try_parse_dates(false) // usa expressão regular
        .with_separator(delimiter as u8)
        .with_has_header(true)
        .with_ignore_errors(true)
        .with_missing_is_null(true)
        .with_infer_schema_length(Some(0)) // inferir com 0 linhas lê só os cabeçalhos
        .with_schema_modify(Box::new(move |schema: Schema| {
            apply_custom_schema_rules(schema, &cols_dtype, Side::Left)
        }))?
        .finish();

    let mut lazyframe_b = result_lazyframe_b?
        //.with_column(col("Alíquota").cast(DataType::Int64))
        .with_column(
            col("^(Período|Data|Dia).*$") // regex
                .str()
                .to_date(options),
        );

    // Exibe os nomes das colunas e os respectivos tipos,
    // percorrendo os pares `(&nome, &tipo)` do schema.
    lazyframe_b.collect_schema()?.iter().enumerate().for_each(
        |(index, (column_name, data_type))| {
            println!(
                "column {:02}: (\"{column_name}\", DataType::{data_type}),",
                index + 1
            );
        },
    );

    println!();

    let df_b = lazyframe_b.collect()?;
    println!("df_b: {df_b}\n");

    // Obtém as colunas do DataFrame
    let values_pb: &Column = df_b.column(value_p)?;

    // Obtém as colunas com into_iter()
    let vec_b: Vec<f64> = values_pb.f64()?.iter().flatten().collect();
    println!("values_pb: {vec_b:?}");

    assert_eq!(vec_a, [3623.56, 7379.51, 6783.56, 106.34, 828.98]);
    assert_eq!(vec_a, vec_b);
    assert_eq!(df_a, df_b);

    Ok(())
}

#[test]
/// `cargo test -- --show-output read_csv_file_v2`
fn read_csv_file_v2() -> JoinResult<()> {
    unsafe {
        env::set_var("POLARS_FMT_TABLE_ROUNDED_CORNERS", "1"); // cantos arredondados nas tabelas UTF8
        env::set_var("POLARS_FMT_MAX_COLS", "60"); // número máximo de colunas exibidas
        env::set_var("POLARS_FMT_MAX_ROWS", "10"); // número máximo de linhas exibidas
        env::set_var("POLARS_FMT_STR_LEN", "52"); // número máximo de caracteres por valor de texto
    }

    let delimiter = ';';
    let file_path = "src/tests/csv_file02";
    let path_buf = PathBuf::from(file_path);
    let valor_item = coluna(Right, "valor_item"); // "Valor da Nota Proporcional : NF Item (Todos) SOMA"
    let pl_ref_path = PlRefPath::try_from_pathbuf(path_buf)?;

    // --- with_infer_schema_length --- //
    println!("\n### --- with_infer_schema_length --- ###\n");

    let result_lazyframe: PolarsResult<LazyFrame> = LazyCsvReader::new(pl_ref_path)
        .with_encoding(CsvEncoding::LossyUtf8)
        .with_try_parse_dates(true)
        .with_separator(delimiter as u8)
        .with_quote_char(Some(b'"'))
        .with_has_header(true)
        .with_ignore_errors(true)
        .with_null_values(None)
        .with_missing_is_null(true)
        .with_infer_schema_length(Some(10))
        .finish();

    let df_a = result_lazyframe?.collect()?;
    println!("df_a: {df_a}\n");

    // Obtém as colunas do DataFrame
    let values_pa: &Column = df_a.column(valor_item)?;

    // Obtém as colunas com into_iter()
    let vec_a: Vec<f64> = values_pa.f64()?.iter().flatten().collect();
    println!("values_pa: {vec_a:?}\n");

    // --- with_schema --- //
    println!("\n### --- with_schema --- ###\n");

    let lazyframe_b: LazyFrame =
        get_lazyframe_from_csv(Some(file_path.into()), Some(delimiter), Right)?
            .with_row_index(coluna(Right, "count_lines"), Some(0u32));

    let df_b = lazyframe_b.collect()?;
    println!("df_b: {df_b}\n");

    // Obtém as colunas do DataFrame
    let values_pb: &Column = df_b.column(valor_item)?;

    // Obtém as colunas com into_iter()
    let vec_b: Vec<f64> = values_pb.f64()?.iter().flatten().collect();
    println!("values_pb: {vec_b:?}");

    assert_eq!(vec_a, [3623.56, 7379.51, 6783.56, 106.34, 828.98]);
    assert_eq!(vec_a, vec_b);

    Ok(())
}
