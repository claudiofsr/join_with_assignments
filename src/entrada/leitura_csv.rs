use crate::{JoinError, JoinResult, MyColumn, Side, ToLiteralListExpr};
use polars::prelude::*;
use std::{collections::HashMap, path::PathBuf};

// https://docs.rs/polars
// https://pola-rs.github.io/polars/polars/prelude/struct.StrptimeOptions.html
// Recomenda-se construir as consultas diretamente com o polars-lazy:
// as expressões se combinam em agregações e seleções, são avaliadas em
// paralelo e as consultas são otimizadas antes da execução.

pub fn get_lazyframe_from_csv(
    file_path: Option<PathBuf>,
    delimiter: Option<char>,
    side: Side,
) -> JoinResult<LazyFrame> {
    validate_entries(file_path.clone(), delimiter, side)?;

    let mut options = StrptimeOptions {
        format: None,
        strict: false, // se verdadeiro, falha quando uma data não puder ser interpretada
        exact: true,   // exige que o texto inteiro seja a data (ex.: recusa “foo-2021-01-01-bar”)
        cache: true,   // reaproveita as datas já convertidas
    };

    match side {
        Side::Left => options.format = Some("%Y-%-m-%-d".into()),
        Side::Right => options.format = Some("%-d/%-m/%Y".into()),
        Side::Middle => {
            return Err(JoinError::InvalidSide(side.to_string()));
        }
    }

    let replacement_expr: Expr = build_null_expression(true)?;

    // Converte as datas.
    let mut lazyframe: LazyFrame = read_csv_lazy(file_path, delimiter, side)?
        .with_columns([replacement_expr])
        .with_column(
            col("^(Período|Data|Dia).*$") // expressão regular
                .str()
                .to_date(options),
        );

    println!("{}\n", lazyframe.clone().collect()?);

    // Exibe os nomes das colunas e os respectivos tipos,
    // percorrendo os pares `(&nome, &tipo)` do schema
    // (mapa de nomes de colunas para tipos de dados).
    lazyframe
        .collect_schema()?
        .iter()
        .enumerate()
        .for_each(|(index, (column_name, data_type))| {
            println!(
                "column {:02}: (\"{column_name}\", DataType::{data_type}),",
                index + 1
            );
        });

    println!();

    Ok(lazyframe)
}

/// Valores interpretados como nulos em todas as colunas.
pub static NULL_VALUES: [&str; 3] = [
    "",           // texto vazio
    "<N/D>",      // marcador específico 1
    "*DIVERSOS*", // marcador específico 2
];

/// Cria a expressão que substitui por NULL, após remover os espaços das bordas,
/// os valores das colunas selecionadas.
///
/// São substituídos os valores presentes na lista [`NULL_VALUES`].
pub fn build_null_expression(apply_to_all_columns: bool) -> PolarsResult<Expr> {
    // Series com os textos tratados como marcadores de nulo.
    let series = Series::new("null_vals".into(), NULL_VALUES);
    let literal_series: Expr = series.to_list_expr()?;

    // Lógica de substituição conforme o parâmetro.
    let replacement_expr: Expr = if apply_to_all_columns {
        // Modo universal: todas as colunas, comparando a representação em texto.
        let condition = all() // seleciona o valor da coluna atual
            .as_expr()
            .cast(DataType::String) // converte para String
            .str()
            .strip_chars(lit(NULL)) // remove os espaços das bordas
            .is_in(literal_series, true); // verifica se o texto está na lista

        when(condition) // quando o texto aparado estiver na lista...
            .then(lit(NULL)) // ...substitui o valor original por NULL
            .otherwise(all()) // caso contrário, mantém o valor original
            .name()
            .keep() // mantém o nome original da coluna
    } else {
        // Modo somente texto: apenas colunas String.
        let string_cols_selector = dtype_col(&DataType::String).as_selector().as_expr();

        let condition = string_cols_selector // seleciona somente as colunas String
            .clone() // o clone é usado em `otherwise`
            .str()
            .strip_chars(lit(NULL)) // remove os espaços das bordas
            .is_in(literal_series, true); // verifica se o texto está na lista

        when(condition) // quando o texto aparado estiver na lista...
            // ...substitui por NULL (o cast mantém o tipo String);
            .then(lit(NULL).cast(DataType::String))
            // caso contrário, mantém o texto original.
            .otherwise(string_cols_selector)
            .name()
            .keep() // mantém o nome original da coluna
    };

    Ok(replacement_expr)
}

/// Se forem válidos, exibe o caminho, o delimitador e o lado.
fn validate_entries(
    file_path: Option<PathBuf>,
    delimiter: Option<char>,
    side: Side,
) -> PolarsResult<()> {
    match file_path {
        Some(p) if p.is_file() => println!("file path: {p:#?}"),
        _ => {
            eprintln!("fn validate_entries()");
            eprintln!("file_path: {file_path:?}");
            return Err(PolarsError::InvalidOperation("file_path error!".into()));
        }
    };

    match delimiter {
        Some(d) => println!("delimiter: {d:?}"),
        None => {
            eprintln!("fn validate_entries()");
            eprintln!("delimiter: {delimiter:?}");
            return Err(PolarsError::InvalidOperation("delimiter error!".into()));
        }
    };

    match side {
        Side::Left | Side::Right => println!("side: {side:?}"),
        Side::Middle => {
            eprintln!("fn validate_entries()");
            eprintln!("side: {side:?}");
            return Err(PolarsError::InvalidOperation(
                "The middle side is not valid!".into(),
            ));
        }
    };

    Ok(())
}

/// Ajusta o schema obtido dos cabeçalhos do CSV: aplica os tipos do mapa
/// predefinido e usa String para as demais colunas.
/// Recebe o schema por valor e devolve o novo schema.
pub(crate) fn apply_custom_schema_rules(
    schema: Schema, // schema de entrada, inferido dos cabeçalhos
    cols_dtype_map: &HashMap<&'static str, DataType>, // mapa de tipos definidos
    side: Side,     // lado (contexto)
) -> PolarsResult<Schema> {
    // Nova lista de campos com os tipos desejados, preservando a ordem.
    let mut modified_fields: Vec<Field> = Vec::with_capacity(schema.len());

    // Percorre os campos do cabeçalho do CSV.
    for field in schema.iter_fields() {
        let col_name = field.name().as_str();
        match cols_dtype_map.get(col_name) {
            Some(desired_dtype) => {
                // Coluna presente no mapa: usa o tipo definido.
                modified_fields.push(Field::new(col_name.into(), desired_dtype.clone()));
            }
            None => {
                // Coluna ausente do mapa: mantém como String e avisa.
                eprintln!("Insert DataType for column '{col_name}' in Column {side:?}!");
                modified_fields.push(Field::new(col_name.into(), DataType::String));
            }
        }
    }

    // Cria e devolve o novo schema
    // a partir do Vec<Field> montado.
    let new_schema = Schema::from_iter(modified_fields);

    Ok(new_schema)
}

/// Lê um arquivo CSV em um LazyFrame,
/// ajustando o schema conforme o mapa de tipos.
fn read_csv_lazy(
    file_path: Option<PathBuf>, // caminho do arquivo CSV
    delimiter: Option<char>,    // caractere delimitador
    side: Side,                 // lado (determina o schema)
) -> JoinResult<LazyFrame> {
    match (&file_path, delimiter) {
        (Some(path), Some(separator)) => {
            // Obtém os nomes e tipos esperados das colunas antes da closure.
            let cols_dtype: HashMap<&str, DataType> = MyColumn::get_cols_dtype(side);

            let pl_ref_path = PlRefPath::try_from_path(path)?;

            // LazyCsvReader para processar o arquivo de forma preguiçosa.
            let result_lazyframe: JoinResult<LazyFrame> =
                LazyCsvReader::new(pl_ref_path) // inicia o leitor no caminho informado
                    .with_encoding(CsvEncoding::LossyUtf8) // UTF-8 com conversão tolerante
                    .with_try_parse_dates(false) // sem interpretação automática de datas na leitura
                    .with_separator(separator as u8) // delimitador de colunas
                    .with_quote_char(Some(b'"')) // caractere de aspas
                    .with_has_header(true) // o arquivo tem linha de cabeçalho
                    .with_ignore_errors(true) // prossegue mesmo com erros de interpretação
                    .with_null_values(None) // os nulos são tratados em build_null_expression()
                    .with_missing_is_null(true) // campos ausentes são nulos
                    // Inferir com 0 linhas lê só os cabeçalhos (nomes das colunas).
                    .with_infer_schema_length(Some(0))
                    // Ajusta o schema na função auxiliar; a closure apenas adapta a
                    // assinatura da API do Polars e repassa os dados capturados.
                    .with_schema_modify(|schema: Schema| {
                        apply_custom_schema_rules(schema, &cols_dtype, side)
                    })? // '?' trata o erro de with_schema_modify
                    .with_rechunk(true) // rechunk
                    .finish() // finaliza a configuração e obtém o LazyFrame
                    .map_err(|e| JoinError::CSVReadError(e, path.clone()));

            result_lazyframe // devolve o LazyFrame
        }
        // Falta o caminho do arquivo ou o delimitador.
        _ => {
            // Criar uma mensagem de erro mais detalhada
            let mut message = String::from("Missing essential CSV read configuration.");
            if file_path.is_none() {
                message.push_str(" File path is missing.");
            }
            if delimiter.is_none() {
                message.push_str(" Delimiter is missing.");
            }

            Err(JoinError::IncompleteCsvConfig {
                message,
                file_path,
                delimiter,
            })
        }
    }
}

#[cfg(test)]
#[path = "../tests/entrada/read_csv.rs"]
mod tests_read_csv;

#[cfg(test)]
#[path = "../tests/entrada/replace_values_with_null.rs"]
mod tests_replace_values_with_null;
