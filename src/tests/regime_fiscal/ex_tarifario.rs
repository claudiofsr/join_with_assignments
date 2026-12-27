use super::*;

#[test]
fn descricao_indica_ex_reconhece_variacoes() {
    for descricao in [
        "Preparação composta Ex 02",
        "EX-02",
        "ex.2",
        "xarope ex02 concentrado",
        "Ex: 2",
    ] {
        assert!(descricao_indica_ex(descricao, 2), "{descricao}");
    }
}

#[test]
fn descricao_indica_ex_rejeita_falsos_positivos() {
    for descricao in [
        "",
        "Ex 01",
        "Ex 021",
        "Extrato 02",
        "complex 02",
        "sem tarifario",
    ] {
        assert!(!descricao_indica_ex(descricao, 2), "{descricao}");
    }
}

#[test]
fn preparacao_composta_2106_90_10_somente_ex_02_e_monofasica() {
    assert!(base_legal_de_incidencia_monofasica(21069010, "Preparação composta Ex 02").is_some());
    // Ex 01: alíquota zero (Lei nº 10.865/2004, art. 28, VII), não monofásico.
    assert_eq!(
        base_legal_de_incidencia_monofasica(21069010, "Preparação composta Ex 01"),
        None
    );
    assert_eq!(base_legal_de_incidencia_monofasica(21069010, ""), None);
}

#[test]
fn bebidas_frias_citam_os_artigos_14_e_25() {
    let base = base_legal_de_incidencia_monofasica(22021000, "").unwrap_or_default();
    assert!(base.contains("Arts. 14 e 25"), "{base}");
}

#[test]
fn test_posicao_30_02_conforme_art_452_da_in_2121() {
    let codigos = [
        30021100, 30021400, 30021500, 30024910, 30024992, 30024999, 30025900, 30029000,
    ];
    for ncm in codigos {
        let base = base_legal_de_incidencia_monofasica(ncm, "Produto farmacêutico");
        assert!(base.is_some(), "NCM {ncm} consta do art. 452");
    }

    for ncm in [30024999, 30025900, 30029000] {
        let base = base_legal_de_incidencia_monofasica(ncm, "Inoculante agrícola");
        assert!(base.is_none(), "NCM {ncm}: inoculante tem Alíquota Zero");
    }
}
