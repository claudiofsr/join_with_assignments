use super::*;
use crate::configure_the_environment;
use std::fs::File;
use std::io::Write;
use tempfile::tempdir;

fn create_csv(dir: &std::path::Path, filename: &str, contents: &str) -> JoinResult<PathBuf> {
    let file_path = dir.join(filename);
    let mut file = File::create(&file_path)?;
    file.write_all(contents.as_bytes())?;
    Ok(file_path)
}

// O teste de sucesso não deveria ter esse problema, pois ele espera Ok(LazyFrame)
#[test]
fn test_read_csv_lazy_success() -> JoinResult<()> {
    let dir = tempdir()?;
    let file_path = create_csv(dir.path(), "data.csv", "col1,col2\n1,a\n2,b")?;

    let lazy_frame = read_csv_lazy(Some(file_path), Some(','), Side::Left)?;

    let df = lazy_frame.collect()?; // Coletar para um DataFrame

    println!("df:\n{df}");

    assert_eq!(df.height(), 2);
    assert_eq!(df.get_column_names(), &["col1", "col2"]);

    Ok(())
}

#[test]
fn test_read_csv_lazy_schema_modify() -> JoinResult<()> {
    configure_the_environment();
    let dir = tempdir()?;
    let csv_content = "Linhas,Registro,Valor Total do Item,unknown_csv_col,extra_col_defined_in_map\n\
         10,hello,1.1,u1,true\n\
         <N/D>, world ,2.2,u2,false\n\
         30,test,*DIVERSOS*,u3,"; // obs.: campo vazio em extra_col
    let file_path = create_csv(dir.path(), "test_modify.csv", csv_content)?;
    let lazy_frame = read_csv_lazy(Some(file_path), Some(','), Side::Left)?;
    let df_output = lazy_frame.collect()?;

    println!("df_output:\n{df_output}");

    let df_expected = df! {
        "Linhas" => &[Some(10u64), None, Some(30u64)], // UInt64 com nulo
        "Registro" => &[Some("hello"), Some(" world "), Some("test")], // String sem remover espaços
        "Valor Total do Item" => &[Some(1.1f64), Some(2.2f64), None], // Float64 com nulo
        "unknown_csv_col" => &[Some("u1"), Some("u2"), Some("u3")] as &[Option<&str>], // String (tipo padrão), sem nulos
        "extra_col_defined_in_map" => &[Some("true"), Some("false"), None], // String, com nulo no lugar de ""
    }?;

    println!("df_expected:\n{df_expected}");

    // Compara o DataFrame obtido com o esperado:
    // assert_eq! usa o PartialEq do DataFrame,
    // que compara schema, dimensões e valores (inclusive nulos).
    assert_eq!(
        df_output, df_expected,
        "DataFrame mismatch after schema modify and null handling"
    );

    assert_eq!(
        df_output.schema(),
        df_expected.schema(),
        "DataFrame mismatch schema"
    );

    Ok(())
}

#[test]
fn test_read_csv_lazy_empty_fields() -> JoinResult<()> {
    configure_the_environment();
    let dir = tempdir()?;
    let csv_content = "Linhas,Registro,Valor Total do Item\n10,,1.1\n,hello,2.2\n30, world";
    let file_path = create_csv(dir.path(), "empty_fields.csv", csv_content)?;
    let lazy_frame = read_csv_lazy(Some(file_path), Some(','), Side::Left)?;
    let df_output = lazy_frame.collect()?;

    println!("df_output:\n{df_output}");

    let df_expected = df! {
        "Linhas" => &[Some(10u64), None, Some(30u64)], // UInt64 com nulo
        "Registro" => &[None, Some("hello"), Some(" world")], // String sem remover espaços
        "Valor Total do Item" => &[Some(1.1f64), Some(2.2f64), None], // Float64 com nulo
    }?;

    println!("df_expected:\n{df_expected}");

    assert_eq!(
        df_output, df_expected,
        "DataFrame mismatch after schema modify and null handling"
    );

    assert_eq!(
        df_output.schema(),
        df_expected.schema(),
        "DataFrame mismatch schema"
    );

    Ok(())
}

#[test]
fn test_read_csv_lazy_error_on_missing_file_path() {
    // A função retorna JoinResult<LazyFrame>, então o Ok type é LazyFrame
    let result = read_csv_lazy(None, Some(','), Side::Left);

    assert!(result.is_err());

    match result.err() {
        Some(JoinError::IncompleteCsvConfig {
            message,
            file_path,
            delimiter,
        }) => {
            assert!(message.contains("File path is missing."));
            assert!(file_path.is_none());
            assert_eq!(delimiter, Some(','));
        }
        // para cobrir o caso None (se result fosse Ok) e o caso de um erro de tipo diferente.
        e => panic!(
            "Esperava JoinError::IncompleteCsvConfig, mas obteve: {:?}",
            e
        ),
    }
}

#[test]
fn test_read_csv_lazy_error_on_missing_delimiter() {
    let dir = tempdir().unwrap();
    let file_path = create_csv(dir.path(), "dummy.csv", "a,b\n1,2").unwrap();
    let file_path_clone = file_path.clone();

    let result = read_csv_lazy(Some(file_path), None, Side::Left);

    assert!(result.is_err());

    match result.err() {
        Some(JoinError::IncompleteCsvConfig {
            message,
            file_path,
            delimiter,
        }) => {
            assert!(message.contains("Delimiter is missing."));
            assert_eq!(file_path, Some(file_path_clone));
            assert!(delimiter.is_none());
        }
        e => panic!(
            "Esperava JoinError::IncompleteCsvConfig, mas obteve: {:?}",
            e
        ),
    }
}
