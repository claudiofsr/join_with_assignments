use super::*;

#[test]
fn formatar_lazyframe_preserva_chave_alfanumerica_em_ambos_os_lados() -> JoinResult<()> {
    const LIMPA: &str = "35260712ABC345000190550010000000011000000019";
    let suja = LIMPA.to_ascii_lowercase();
    let mut normalizadas = Vec::new();
    for side in [Left, Right] {
        let count_lines = coluna(side, "count_lines");
        let chave = coluna(side, "chave");
        let ncm = coluna(side, "ncm");
        let dataframe: DataFrame = df![
            count_lines => [0u32],
            chave => [suja.as_str()],
            ncm => ["12345678"],
        ]?;
        let resultado = formatar_lazyframe(dataframe.lazy(), side)?.collect()?;
        normalizadas.push(resultado.column(chave)?.str()?.get(0).map(str::to_owned));
    }
    assert_eq!(
        normalizadas,
        vec![Some(LIMPA.to_string()), Some(LIMPA.to_string())]
    );
    Ok(())
}
