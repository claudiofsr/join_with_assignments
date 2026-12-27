use super::*;

#[test]
fn test_insumos_agropecuary_e_limites() {
    // Capítulo 31 - Fertilizante (8 dígitos)
    assert!(
        base_legal_de_aliquota_zero(31021010, "").is_some(),
        "FALHA: NCM 31021010 de Fertilizante deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso I."
    );

    // Posição 38.08 - Defensivos Agrícolas
    assert!(
        base_legal_de_aliquota_zero(38089111, "Herbicida Glifosato").is_some(),
        "FALHA: Defensivo Agrícola (38089111) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso II."
    );

    // Sementes destinadas à semeadura (Lei nº 10.925/2004, Art. 1º, Inciso III)
    assert!(
        base_legal_de_aliquota_zero(12011000, "Semente de Soja").is_some(),
        "FALHA: Semente de Soja (12011000) não foi enquadrada. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );
    assert!(
        base_legal_de_aliquota_zero(10019100, "Semente de Trigo p/ plantio").is_some(),
        "FALHA: Semente de Trigo (10019100) deve ser enquadrada no benefício. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );
    assert!(
        base_legal_de_aliquota_zero(10051000, "Sementes de Milho Híbrido").is_some(),
        "FALHA: Sementes de Milho para plantio (10051000) devem ser enquadradas. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );
    assert!(
        base_legal_de_aliquota_zero(10031000, "Sementes de Cevada p/ semeadura").is_some(),
        "FALHA: Sementes de Cevada (10031000) devem ser enquadradas. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );
    assert!(
        base_legal_de_aliquota_zero(10041000, "Sementes de Aveia p/ plantio").is_some(),
        "FALHA: Sementes de Aveia (10041000) devem ser enquadradas. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );
    assert!(
        base_legal_de_aliquota_zero(10021000, "Semente de Centeio selecionada").is_some(),
        "FALHA: Sementes de Centeio (10021000) devem ser enquadradas. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );
    assert!(
        base_legal_de_aliquota_zero(10061010, "Arroz em casca para semeadura").is_some(),
        "FALHA: Arroz para semeadura (10061010) deve ser enquadrado. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );
    assert!(
        base_legal_de_aliquota_zero(10071000, "Sorgo granífero para semeadura").is_some(),
        "FALHA: Sorgo para semeadura (10071000) deve ser enquadrado. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );
    assert!(
        base_legal_de_aliquota_zero(12092100, "Mudas de alfalfa para semeadura").is_some(),
        "FALHA: Mudas/Sementes sob a posição 12.09 (12092100) devem receber o benefício de plantio. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );

    // Descaracterização de Grãos como Sementes de Semeadura
    assert_eq!(
        base_legal_de_aliquota_zero(12011000, "Grãos comerciais de Soja para refino"),
        None,
        "FALHA: Grãos comerciais ordinários não devem receber Alíquota Zero de Sementes. Lei nº 10.925/2004, Art. 1º, Inciso III."
    );

    // Corretivos de Solo (Capítulo 25)
    assert!(
        base_legal_de_aliquota_zero(25210000, "Corretivo de solo calcário").is_some(),
        "FALHA: Corretor calcário do Cap 25 não foi enquadrado. Lei nº 10.925/2004, Art. 1º, Inciso IV."
    );
    assert_eq!(
        base_legal_de_aliquota_zero(25010011, "Sal de cozinha refinado"),
        None,
        "FALHA: Sal de cozinha puro não deve herdar Alíquota Zero de corretor mineral."
    );
}

#[test]
fn test_cesta_basica_graos_e_derivados() {
    // Arroz (8 dígitos)
    assert!(
        base_legal_de_aliquota_zero(10062000, "").is_some(),
        "FALHA: Arroz integral (10062000) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso V."
    );

    // Feijão (7 dígitos)
    assert!(
        base_legal_de_aliquota_zero(7133319, "").is_some(),
        "FALHA: Feijão (0713.33.19 -> 7133319) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso V."
    );

    // Farinha de Mandioca / Sagu
    assert!(
        base_legal_de_aliquota_zero(11062000, "").is_some(),
        "FALHA: Farinha de Mandioca (11062000) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso V."
    );
}

#[test]
fn test_leite_derivados_e_exclusoes_queijo() {
    // Leite Líquido Fluido (7 dígitos)
    assert!(
        base_legal_de_aliquota_zero(4011010, "Leite Fluido Pasteurizado Integral").is_some(),
        "FALHA: Leite fluido (0401.10.10 -> 4011010) não foi enquadrado. Lei nº 10.925/2004, Art. 1º, Inciso XI."
    );

    // Leite em Pó (NCM 0402.10.10 -> 4021010)
    assert!(
        base_legal_de_aliquota_zero(4021010, "Leite em Pó Desnatado").is_some(),
        "FALHA: Leite em pó (0402.10.10 -> 4021010) não foi enquadrado. Lei nº 10.925/2004, Art. 1º, Inciso XI."
    );

    // Fórmulas Infantis (NCM 1901.10.10)
    assert!(
        base_legal_de_aliquota_zero(19011010, "Fórmula Infantil em pó").is_some(),
        "FALHA: Formula Infantil de nutrição humana (19011010) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso XI."
    );
    assert_eq!(
        base_legal_de_aliquota_zero(19011010, "Outro de r_derivado lácteo não infantil"),
        None,
        "FALHA: Produtos do Capítulo 19 não qualificados como fórmulas infantis por descrição não possuem Alíquota Zero."
    );

    // Queijo Prato (NCM 0406.10.10 -> 4061010)
    assert!(
        base_legal_de_aliquota_zero(4061010, "Queijo Prato Fatiado").is_some(),
        "FALHA: Queijo Prato (0406.10.10 -> 4061010) não foi enquadrado. Lei nº 10.925/2004, Art. 1º, Inciso XII."
    );

    // Queijo Gorgonzola - Excluído do benefício da cesta básica
    assert_eq!(
        base_legal_de_aliquota_zero(4061010, "Queijo Gorgonzola Tipo Azul"),
        None,
        "FALHA: Queijos nobres como Gorgonzola são excluídos da Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso XII."
    );
}

#[test]
fn test_trigo_e_massas_alimenticias() {
    // Farinha de Trigo
    assert!(
        base_legal_de_aliquota_zero(11010010, "").is_some(),
        "FALHA: Farinha de Trigo (11010010) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso XIV."
    );

    // Trigo em grão
    assert!(
        base_legal_de_aliquota_zero(10019900, "").is_some(),
        "FALHA: Trigo em grão (10019900) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso XV."
    );

    // Massas Alimentícias (Macarrão)
    assert!(
        base_legal_de_aliquota_zero(19021900, "").is_some(),
        "FALHA: Macarrão/Massas (19021900) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso  XVIII."
    );
}

#[test]
fn test_carnes_e_peixes_fronteiras() {
    // Carne Bovina Fresca (NCM 0201.30.00 -> 2013000)
    assert!(
        base_legal_de_aliquota_zero(2013000, "").is_some(),
        "FALHA: Carne Bovina (0201.30.00 -> 2013000) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso XIX, alínea 'a'."
    );

    // Carne Suína Congelada (NCM 0203.29.00 -> 2032900)
    assert!(
        base_legal_de_aliquota_zero(2032900, "").is_some(),
        "FALHA: Carne Suína (0203.29.00 -> 2032900) deve possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso XIX, alínea 'b'."
    );

    // Peixe Fresco (NCM 0302.11.00 -> 3021100)
    assert!(
        base_legal_de_aliquota_zero(3021100, "").is_some(),
        "FALHA: Peixes Frescos (0302.11.00 -> 3021100) devem possuir Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso XX, alínea 'a'."
    );

    // Peixe Excluído Expressamente (NCM 0302.90.00 -> 3029000)
    assert_eq!(
        base_legal_de_aliquota_zero(3029000, ""),
        None,
        "FALHA: Subprodutos/Desperdícios de Peixe (3029000) são excluídos da Alíquota Zero. Lei nº 10.925/2004, Art. 1º, Inciso XX, alínea 'a'."
    );
}

#[test]
fn test_quimicos_excesso_e_limites() {
    // Sucralose (NCM 2932.14.00)
    assert!(
        base_legal_de_aliquota_zero(29321400, "Sucralox puro").is_some(),
        "FALHA: Sucralose (29321400) não foi enquadrada. Decreto nº 6.426/2008, Art. 1º."
    );

    // Lactato de Cálcio (NCM 2918.11.00)
    assert!(
        base_legal_de_aliquota_zero(29181100, "LACTATO DE CALCIO").is_some(),
        "FALHA: Lactato de Cálcio não foi enquadrado. Decreto nº 6.426/2008, Art. 1º."
    );

    // Químico Genérico do Cap 29 não listado
    assert_eq!(
        base_legal_de_aliquota_zero(29181100, "Outro composto genérico"),
        None,
        "FALHA: Composto químico genérico não listado no anexo do Decreto nº 6.426/2008 não deve ter Alíquota Zero."
    );
}

#[test]
fn test_aerogeradores_e_bicicletas() {
    // Pás eólicas (NCM 8503.00.90 Ex 01)
    assert!(
        base_legal_de_aliquota_zero(85030090, "Nacele de aerogerador").is_some(),
        "FALHA: Partes de aerogeradores (85030090 Ex 01) devem possuir Alíquota Zero. Lei nº 10.865/2004, Art. 28, XXXVII."
    );
    assert_eq!(
        base_legal_de_aliquota_zero(85030090, "Partes genéricas de motores elétricos"),
        None,
        "FALHA: Partes genéricas que não pertencem ao Ex 01 de aerogeradores são tributadas normalmente."
    );

    // Pneus de bicicletas (NCM 4011.50.00)
    assert!(
        base_legal_de_aliquota_zero(40115000, "").is_some(),
        "FALHA: Pneus de bicicletas (40115000) devem possuir Alíquota Zero. Lei nº 13.097/2015, Art. 147."
    );

    // Câmaras de ar de bicicletas (NCM 4013.20.00)
    assert!(
        base_legal_de_aliquota_zero(40132000, "").is_some(),
        "FALHA: Câmaras de ar de bicicletas (40132000) devem possuir Alíquota Zero. Lei nº 13.097/2015, Art. 147."
    );
}

#[test]
fn test_frutas_horticolas_e_ovos() {
    // Hortícolas (Capítulo 7 -> 7 dígitos)
    assert!(
        base_legal_de_aliquota_zero(7011000, "Batata fresca").is_some(),
        "FALHA: Batatas frescas/hortícolas (0701.10.00 -> 7011000) devem possuir Alíquota Zero. Lei nº 10.865/2004, Art. 28, Inciso III."
    );

    // Batata-Doce (0714.20.00 -> 7142000)
    assert!(
        base_legal_de_aliquota_zero(7142000, "Batata-doce in natura").is_some(),
        "FALHA: Batata-doce (0714.20.00 -> 7142000) deve possuir Alíquota Zero. Lei nº 10.865/2004, Art. 28, Inciso III."
    );

    // Frutas (Capítulo 8 -> 7 dígitos)
    assert!(
        base_legal_de_aliquota_zero(8081000, "Maçã fresca").is_some(),
        "FALHA: Maçãs frescas/frutas (0808.10.00 -> 8081000) devem possuir Alíquota Zero. Lei nº 10.865/2004, Art. 28, Inciso III."
    );

    // Ovos frescos (NCM 0407.21.00 -> 4072100)
    assert!(
        base_legal_de_aliquota_zero(4072100, "").is_some(),
        "FALHA: Ovos frescos (0407.21.00 -> 4072100) devem possuir Alíquota Zero. Lei nº 10.865/2004, Art. 28, Inciso III."
    );
}

#[test]
fn test_aeronaves_e_embarcacoes() {
    // Helicóptero comercial (NCM 8802.11.00)
    assert!(
        base_legal_de_aliquota_zero(88021100, "").is_some(),
        "FALHA: Aeronaves (88021100) devem possuir Alíquota Zero. Lei nº 10.865/2004, Art. 28, Inciso IV."
    );

    // Drone para transporte de passageiros (NCM 8806.10.00): art. 71, I, da IN 2121.
    assert!(base_legal_de_aliquota_zero(88061000, "").is_some());
    // Demais drones (posição 88.06) permanecem tributados.
    assert_eq!(base_legal_de_aliquota_zero(88062100, ""), None);

    // Navios e Embarcações (NCM 8901.20.00): o Art. 28, X, trata de materiais, não de navios.
    assert_eq!(base_legal_de_aliquota_zero(89012000, ""), None);
}

#[test]
fn test_bebidas_frias_preparacoes_compostas() {
    // Preparações compostas Ex 01 (NCM 2106.90.10 Ex 01)
    assert!(
        base_legal_de_aliquota_zero(21069010, "Concentrado para refrigerante Ex 01").is_some(),
        "FALHA: Preparações Ex 01 devem possuir Alíquota Zero. Lei nº 10.865/2004, Art. 28, Inciso VII."
    );

    // Preparações compostas Ex 02 (Tributada na monofasia)
    assert_eq!(
        base_legal_de_aliquota_zero(21069010, "Bebida pronta Ex 02"),
        None,
        "FALHA: Preparações Ex 02 não possuem Alíquota Zero. Lei nº 10.865/2004, Art. 28, Inciso VII."
    );
}

#[test]
fn test_bens_de_acessibilidade() {
    // Impressoras braille (NCM 8443.32.22)
    assert!(
        base_legal_de_aliquota_zero(84433222, "").is_some(),
        "FALHA: Impressoras Braille (84433222) devem possuir Alíquota Zero. Lei nº 10.865/2004, Art. 8º, § 12."
    );

    // Aparelhos auditivos (NCM 9021.40.00)
    assert!(
        base_legal_de_aliquota_zero(90214000, "").is_some(),
        "FALHA: Aparelhos auditivos (90214000) devem possuir Alíquota Zero. Lei nº 10.865/2004, Art. 8º, § 12."
    );
}

#[test]
fn test_drawback_integrado() {
    assert!(
        base_legal_de_aliquota_zero(
            99999999,
            "Importação de chapas sob amparo do Drawback integrado"
        )
        .is_some(),
        "FALHA: Operações vinculadas ao Drawback devem herdar o enquadramento de suspensão convertida em Alíquota Zero. Lei nº 11.945/2009, Art. 13."
    );
}
