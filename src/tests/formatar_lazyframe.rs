use super::*;

/// `cargo test -- --show-output formatar_lazyframe_padroniza_ambos_os_lados`
#[test]
fn formatar_lazyframe_padroniza_ambos_os_lados() -> JoinResult<()> {
    for side in [Left, Right] {
        let count_lines = coluna(side, "count_lines");
        let chave = coluna(side, "chave");
        let ncm = coluna(side, "ncm");

        let dataframe: DataFrame = df![
            count_lines => [0u32, 1],
            chave => ["12.34-56", "ab12"],
            ncm => ["12345678", "1234567"],
            "Valor Teste" => [1.234, 2.346],
        ]?;

        let resultado: DataFrame = formatar_lazyframe(dataframe.lazy(), side)?.collect()?;

        let linhas: Vec<Option<u64>> = resultado.column(count_lines)?.u64()?.iter().collect();
        let chaves: Vec<Option<&str>> = resultado.column(chave)?.str()?.iter().collect();
        let ncms: Vec<Option<&str>> = resultado.column(ncm)?.str()?.iter().collect();
        let valores: Vec<Option<f64>> = resultado.column("Valor Teste")?.f64()?.iter().collect();

        assert_eq!(linhas, vec![Some(0), Some(1)], "{side:?}");
        assert_eq!(chaves, vec![Some("123456"), Some("AB12")], "{side:?}");
        assert_eq!(
            ncms,
            vec![Some("1234.56.78"), Some("0123.45.67")],
            "{side:?}"
        );
        assert_eq!(valores, vec![Some(1.23), Some(2.35)], "{side:?}");
    }

    Ok(())
}
