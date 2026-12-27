//! `cargo test -- --show-output tests_argumentos`

use super::*;

fn ler(extras: &[&str]) -> Result<Arguments, clap::Error> {
    let base = ["join-with-assignments", "-1", "efd.csv", "-2", "docs.csv"];
    Arguments::try_parse_from(base.iter().chain(extras))
}

#[test]
fn somente_delimitadores_e_memoria_sao_preferencias() {
    let salvas = Preferencias {
        delimiter_input_1: ';',
        delimiter_output: '#',
        ..Preferencias::default()
    };
    let (args, gravadas) = ler(&["-d", "tab"]).unwrap().aplicar_preferencias(salvas);

    assert_eq!(args.delimiter_input_1, Some(';'));
    assert_eq!(args.delimiter_output, Some('\t'));
    assert_eq!(gravadas.delimiter_output, '\t');
    assert_eq!(args.date_start, None);
    assert!(!args.print_csv);
}

#[test]
fn opcoes_sao_ativadas_somente_pela_presenca() {
    let padrao = ler(&[]).unwrap();
    assert!(!padrao.print_csv && !padrao.no_xlsx && !padrao.keep_null_columns);

    let ativadas = ler(&["-c", "-p", "-o", "-e", "-k", "-x", "-q"]).unwrap();
    assert!(ativadas.print_csv && ativadas.print_parquet && ativadas.no_xlsx);
    assert!(ativadas.operacoes_de_creditos && ativadas.excluir_saidas);
    assert!(ativadas.keep_null_columns && ativadas.quiet);

    for opcao in ["-c", "-p", "-o", "-e", "-k", "-x", "-q"] {
        assert!(ler(&[opcao, "true"]).is_err(), "{opcao} true");
    }
}

#[test]
fn periodo_invalido_e_recusado() {
    for periodo in ["202413", "202400", "2024", "2024-1", "abcdef"] {
        assert!(ler(&["-s", periodo]).is_err(), "{periodo}");
    }
    assert_eq!(ler(&["-s", "202401"]).unwrap().date_start, Some(202401));

    let invertido = ler(&["-s", "202412", "-f", "202401"]).unwrap();
    assert!(invertido.validar_periodo().is_err());
}

#[test]
fn delimitador_deve_ser_um_caractere_ascii() {
    assert_eq!(ler_delimitador("|"), Ok('|'));
    assert_eq!(ler_delimitador("tab"), Ok('\t'));
    assert_eq!(ler_delimitador(r"\t"), Ok('\t'));
    assert!(ler_delimitador("||").is_err());
    assert!(ler_delimitador("§").is_err());
    assert!(ler_delimitador("").is_err());
}

#[test]
fn exemplos_dispensa_arquivos_obrigatorios() {
    let args = Arguments::try_parse_from(["join-with-assignments", "-X"])
        .expect("-X deve ser aceito sem arquivos");
    assert!(args.exemplos);
    assert!(
        Arguments::try_parse_from(["join-with-assignments"]).is_err(),
        "sem -X, file1 e file2 são obrigatórios"
    );
}
