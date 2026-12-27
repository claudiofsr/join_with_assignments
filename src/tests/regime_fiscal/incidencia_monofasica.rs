use super::*;

#[test]
fn test_exclusao_gasolina_aviacao() {
    // NCM de Gasolina de Aviação deve retornar None pelo bloco de exclusões
    assert_eq!(base_legal_de_incidencia_monofasica(27101251, ""), None);
}

#[test]
fn test_validacao_gasolina_automotiva() {
    // NCM de Gasolina automotiva deve ser devidamente enquadrado
    let result = base_legal_de_incidencia_monofasica(27101259, "");
    assert!(result.is_some());
    assert!(
        result
            .unwrap()
            .contains("Lei nº 9.718/1998, Art. 4º, Inciso I")
    );
}

#[test]
fn test_exclusoes_farma() {
    // NCMs com carboxiamida sob as posições 30.03 e 30.04 devem retornar None
    assert_eq!(base_legal_de_incidencia_monofasica(30039056, ""), None);
    assert_eq!(base_legal_de_incidencia_monofasica(30049046, ""), None);
}

#[test]
fn test_etanol_2025_2027() {
    let result = base_legal_de_incidencia_monofasica(22071010, "");
    assert!(result.is_some());
    assert!(result.unwrap().contains("Lei Complementar nº 214/2025"));
}

#[test]
fn test_combustiveis() {
    assert!(base_legal_de_incidencia_monofasica(27101259, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(27101921, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(27111910, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(27101911, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(38260000, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(22071000, "").is_some());
}

#[test]
fn test_farmaceuticos_posicoes_inteiras() {
    assert!(base_legal_de_incidencia_monofasica(30010000, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(30019090, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(30032000, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(30041010, "").is_some());
}

#[test]
fn test_farmaceuticos_excecoes() {
    assert!(base_legal_de_incidencia_monofasica(30039056, "").is_none());
    assert!(base_legal_de_incidencia_monofasica(30049046, "").is_none());
}

#[test]
fn test_farmaceuticos_itens_especificos_modernos() {
    // Teste de compatibilidade histórica e migração NCM 2022
    assert!(base_legal_de_incidencia_monofasica(30021015, "").is_some()); // Antigo
    assert!(base_legal_de_incidencia_monofasica(30021215, "").is_some()); // Novo (Imunoglobulinas)
    assert!(base_legal_de_incidencia_monofasica(30021300, "").is_some()); // Novo (Anticorpos Monoclonais)
    assert!(base_legal_de_incidencia_monofasica(30024115, "").is_some()); // Novo (Vacina Humana)
    assert!(base_legal_de_incidencia_monofasica(30051010, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(30066000, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(38221100, "").is_some()); // Reagentes em suporte
}

#[test]
fn test_perfumaria_e_cosmeticos() {
    assert!(base_legal_de_incidencia_monofasica(33030010, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(33049990, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(33051000, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(33061000, "").is_none()); // Excluída pelo caput (Higiene bucal)
    assert!(base_legal_de_incidencia_monofasica(33072010, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(34011190, "").is_some());
}

#[test]
fn test_pneumaticos_excecoes() {
    // Pneus e câmaras de uso geral devem retornar o enquadramento monofásico
    assert!(base_legal_de_incidencia_monofasica(40111000, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(40131000, "").is_some());

    // Pneus e câmaras de bicicletas também devem ser enquadrados aqui na regra geral
    assert!(base_legal_de_incidencia_monofasica(40115000, "").is_some());
    assert!(base_legal_de_incidencia_monofasica(40132000, "").is_some());
}

#[test]
fn test_bebidas_frias() {
    assert!(base_legal_de_incidencia_monofasica(22011000, "").is_some()); // Águas minerais
    assert!(base_legal_de_incidencia_monofasica(22021000, "").is_some()); // Refrigerantes
    assert!(base_legal_de_incidencia_monofasica(22030000, "").is_some()); // Cervejas
    assert!(base_legal_de_incidencia_monofasica(21069010, "Preparação composta Ex 02").is_some()); // Preparações compostas
}

#[test]
fn test_veiculos_e_maquinas() {
    assert!(base_legal_de_incidencia_monofasica(87032100, "").is_some()); // Carros de passeio
    assert!(base_legal_de_incidencia_monofasica(87042110, "").is_some()); // Caminhões
    assert!(base_legal_de_incidencia_monofasica(87111000, "").is_some()); // Motos
    assert!(base_legal_de_incidencia_monofasica(84295119, "").is_some()); // Escavadeiras
    assert!(base_legal_de_incidencia_monofasica(84248221, "").is_some()); // Pulverizador NCM 2022
}

#[test]
fn test_autopecas_estrito() {
    assert!(base_legal_de_incidencia_monofasica(85114000, "").is_some()); // Motores de arranque
    assert!(base_legal_de_incidencia_monofasica(84133010, "").is_some()); // Bomba de combustível de veículo
    assert!(base_legal_de_incidencia_monofasica(84137010, "").is_none()); // Bomba centrífuga genérica (Não-monofásica)
    assert!(base_legal_de_incidencia_monofasica(84151011, "").is_none()); // Ar-condicionado de parede (Não-monofásico)
}

#[test]
fn test_nao_monofasicos() {
    assert!(base_legal_de_incidencia_monofasica(10063011, "").is_none()); // Arroz
    assert!(base_legal_de_incidencia_monofasica(0, "").is_none());
}

// ====================================================================
// 1. TESTES DE COMBUSTÍVEIS E DERIVADOS (Lei nº 9.718/1998)
// ====================================================================

#[test]
fn test_limites_gasolina_e_aviacao() {
    // Gasolina automotiva padrão (NCM 2710.12.59)
    let gasolina = base_legal_de_incidencia_monofasica(27101259, "");
    assert!(
        gasolina.is_some(),
        "FALHA: NCM de Gasolina automotiva (27101259) deve ser enquadrado como monofásico. Legislação: Lei nº 9.718/1998, Art. 4º, Inciso I."
    );
    assert!(
        gasolina.unwrap().contains("Art. 4º, Inciso I"),
        "FALHA: Mensagem de retorno incorreta para Gasolina automotiva. Legislação: Lei nº 9.718/1998, Art. 4º, Inciso I."
    );

    // Gasolina de Aviação (NCM 2710.12.51) - Exclusão expressa do regime
    assert_eq!(
        base_legal_de_incidencia_monofasica(27101251, ""),
        None,
        "FALHA: Gasolina de aviação (27101251) deve ser desconsiderada do regime monofásico. Legislação: Lei nº 9.718/1998, Art. 4º, Inciso I (exclui expressamente a gasolina de aviação)."
    );

    // Limites frios adjacentes
    assert_eq!(
        base_legal_de_incidencia_monofasica(27101258, ""),
        None,
        "FALHA: Código limite inferior adjacente (27101258) não deve ser enquadrado como monofásico."
    );
    assert_eq!(
        base_legal_de_incidencia_monofasica(27101260, ""),
        None,
        "FALHA: Código limite superior adjacente (27101260) não deve ser enquadrado como monofásico."
    );
}

#[test]
fn test_limites_diesel_e_misturas() {
    // Óleo diesel convencional (NCM 2710.19.21)
    assert!(
        base_legal_de_incidencia_monofasica(27101921, "").is_some(),
        "FALHA: Óleo diesel fóssil padrão (27101921) deve ser enquadrado como monofásico. Legislação: Lei nº 9.718/1998, Art. 4º, Inciso II."
    );

    // Óleo diesel contendo biodiesel (NCM 2710.20.00)
    assert!(
        base_legal_de_incidencia_monofasica(27102000, "").is_some(),
        "FALHA: Óleo diesel com mistura de biodiesel (27102000) deve ser enquadrado como monofásico. Legislação: Lei nº 9.718/1998, Art. 4º, Inciso II."
    );

    // Limites adjacentes de refino
    assert_eq!(
        base_legal_de_incidencia_monofasica(27101920, ""),
        None,
        "FALHA: Óleo lubrificante ou outra fração adjacente (27101920) não deve herdar o enquadramento do diesel."
    );
    assert_eq!(
        base_legal_de_incidencia_monofasica(27101922, ""),
        None,
        "FALHA: Fração adjacente pesada (27101922) não deve herdar o enquadramento do diesel."
    );
}

#[test]
fn test_gases_liquefeitos_glp_glgn() {
    // Gás Liquefeito de Petróleo - GLP (NCM 2711.19.10)
    assert!(
        base_legal_de_incidencia_monofasica(27111910, "").is_some(),
        "FALHA: GLP convencional (27111910) deve ser enquadrado como monofásico. Legislação: Lei nº 9.718/1998, Art. 4º, Inciso III."
    );

    // GNL (NCM 2711.11.00) é gás natural liquefeito, não GLP: fora do dispositivo.
    assert_eq!(
        base_legal_de_incidencia_monofasica(27111100, ""),
        None,
        "FALHA: GNL (27111100) não é GLP. Legislação: Lei nº 9.718/1998, Art. 4º, Inciso III."
    );

    // Gás Propano Liquefeito Isolado (NCM 2711.12.00) - Fora da regra geral de mistura GLP comercial
    assert_eq!(
        base_legal_de_incidencia_monofasica(27111200, ""),
        None,
        "FALHA: Gás propano liquefeito puro (27111200) não deve ser enquadrado diretamente como GLP monofásico nesta função."
    );
}

#[test]
fn test_etanol_fronteiras_lc_214() {
    // Limite inferior do intervalo (NCM 2207.10.00) - Etanol não desnaturalizado
    let limite_inf = base_legal_de_incidencia_monofasica(22071000, "");
    assert!(
        limite_inf.is_some(),
        "FALHA: Limite inferior de etanol (22071000) deve ser enquadrado. Legislação: Lei nº 9.718/1998, Art. 5º, com redação dada pela Lei Complementar nº 214/2025."
    );
    assert!(
        limite_inf.unwrap().contains("Lei Complementar nº 214/2025"),
        "FALHA: Enquadramento do limite inferior deve referenciar a atualização da LC 214/2025."
    );

    // Limite superior do intervalo (NCM 2207.20.99) - Etanol desnaturalizado
    assert!(
        base_legal_de_incidencia_monofasica(22072099, "").is_some(),
        "FALHA: Limite superior de etanol desnaturalizado (22072099) deve ser enquadrado. Legislação: Lei nº 9.718/1998, Art. 5º, com redação dada pela Lei Complementar nº 214/2025."
    );

    // Teste de ultrapassagem de limite de intervalo (NCM 2207.21.00 - Inexistente, mas serve como teste de barreira)
    assert_eq!(
        base_legal_de_incidencia_monofasica(22072100, ""),
        None,
        "FALHA: Transposição do limite superior (22072100) deve retornar None."
    );

    // Teste de limite inferior imediato (NCM 2207.09.99 - Inexistente, serve como barreira)
    assert_eq!(
        base_legal_de_incidencia_monofasica(22070999, ""),
        None,
        "FALHA: Transposição do limite inferior (22070999) deve retornar None."
    );
}

// ====================================================================
// 2. TESTES DE PRODUTOS FARMACÊUTICOS (Lei nº 10.147/2000)
// ====================================================================

#[test]
fn test_medicamentos_e_exclusoes_carboxiamida() {
    // Exclusão sob a posição 30.03 (NCM 3003.90.56)
    assert_eq!(
        base_legal_de_incidencia_monofasica(30039056, ""),
        None,
        "FALHA: Medicamento com função carboxiamida da posição 30.03 (30039056) deve ser excluído da tributação monofásica. Legislação: Lei nº 10.147/2000, Art. 1º, caput (exclui expressamente o código 3003.90.56)."
    );

    // Código vizinho na posição 30.03 (NCM 3003.90.55) - Deve ser monofásico
    assert!(
        base_legal_de_incidencia_monofasica(30039055, "").is_some(),
        "FALHA: Medicamento adjacente (30039055) deve ser enquadrado no regime monofásico. Legislação: Lei nº 10.147/2000, Art. 1º, Inciso I, alínea 'a'."
    );

    // Exclusão sob a posição 30.04 (NCM 3004.90.46)
    assert_eq!(
        base_legal_de_incidencia_monofasica(30049046, ""),
        None,
        "FALHA: Medicamento com função carboxiamida da posição 30.04 (30049046) deve ser excluído da tributação monofásica. Legislação: Lei nº 10.147/2000, Art. 1º, caput (exclui expressamente o código 3004.90.46)."
    );

    // Código vizinho na posição 30.04 (NCM 3004.90.45) - Deve ser monofásico
    assert!(
        base_legal_de_incidencia_monofasica(30049045, "").is_some(),
        "FALHA: Medicamento adjacente (30049045) deve ser enquadrado no regime monofásico. Legislação: Lei nº 10.147/2000, Art. 1º, Inciso I, alínea 'a'."
    );
}

#[test]
fn test_migracao_reagentes_diagnostico_ncm_2022() {
    // NCM antiga sob a posição 30.06 (NCM 3006.30.11)
    assert!(
        base_legal_de_incidencia_monofasica(30063011, "").is_some(),
        "FALHA: Reagente de diagnóstico legado (30063011) deve ser enquadrado como monofásico. Legislação: Lei nº 10.147/2000, Art. 1º, Inciso I, alínea 'a'."
    );

    // Nova posição após reforma do Sistema Harmonizado (NCM 3822.11.00) - Reagentes em suporte plástico/papel
    assert!(
        base_legal_de_incidencia_monofasica(38221100, "").is_some(),
        "FALHA: Reagente migrado pós-2022 (38221100) deve ser mapeado como monofásico. Legislação: Lei nº 10.147/2000, Art. 1º, Inciso I, alínea 'a' (adequação de nomenclatura)."
    );

    // Limite superior da nova posição de reagentes (NCM 3822.19.90)
    assert!(
        base_legal_de_incidencia_monofasica(38221940, "").is_some(),
        "FALHA: 3822.19.40 consta do art. 452 da IN RFB nº 2.121/2022."
    );
    assert!(
        base_legal_de_incidencia_monofasica(38221990, "").is_none(),
        "FALHA: 3822.19.90 não consta do art. 452 da IN RFB nº 2.121/2022."
    );

    // Excesso de limite de reagentes migrados (NCM 3822.90.00) - Fora da lista de diagnósticos humanos
    assert_eq!(
        base_legal_de_incidencia_monofasica(38229000, ""),
        None,
        "FALHA: Código de reagentes gerais (38229000) não deve herdar o regime de diagnósticos humanos. Legislação: Lei nº 10.147/2000."
    );
}

// ====================================================================
// 3. TESTES DE COSMÉTICOS E HIGIENE (Lei nº 10.147/2000)
// ====================================================================

#[test]
fn test_exclusao_higiene_bucal_3306() {
    // Pasta de dentes / Dentifrícios (NCM 3306.10.00)
    assert_eq!(
        base_legal_de_incidencia_monofasica(33061000, ""),
        None,
        "FALHA: Produtos de higiene bucal/dentifrícios (33061000) são tributados no regime geral. Legislação: Lei nº 10.147/2000, Art. 1º, caput (exclui de forma expressa a totalidade da posição 33.06)."
    );

    // Produtos de cabelo de toucador da posição adjacente 33.05 (NCM 3305.10.00 - Shampoos)
    assert!(
        base_legal_de_incidencia_monofasica(33051000, "").is_some(),
        "FALHA: Shampoos (33051000) devem possuir incidência monofásica. Legislação: Lei nº 10.147/2000, Art. 1º, Inciso I, alínea 'b'."
    );
}

// ====================================================================
// 4. TESTES DE PNEUMÁTICOS (Lei nº 10.485/2002)
// ====================================================================

#[test]
fn test_pneumaticos_limites_e_bicicletas() {
    // Pneus de automóvel (NCM 4011.10.00)
    assert!(
        base_legal_de_incidencia_monofasica(40111000, "").is_some(),
        "FALHA: Pneus novos de carro de passeio (40111000) devem ser enquadrados como monofásicos. Legislação: Lei nº 10.485/2002, Art. 5º, caput."
    );

    // Pneus de bicicleta (NCM 4011.50.00) - Regra geral monofásica (quando fora do incentivo regional da Região Norte)
    assert!(
        base_legal_de_incidencia_monofasica(40115000, "").is_some(),
        "FALHA: Pneus de bicicleta fora da ZFM devem retornar a regra de incidência monofásica geral. Legislação: Lei nº 10.485/2002, Art. 5º, caput."
    );

    // Pneus recauchutados/usados (NCM 4012.11.00) - Não deve ser monofásico
    assert_eq!(
        base_legal_de_incidencia_monofasica(40121100, ""),
        None,
        "FALHA: Pneus recauchutados (40121100) pertencem à posição 40.12, que não é monofásica. Legislação: Lei nº 10.485/2002, Art. 5º (restringe-se exclusivamente às posições 40.11 e 40.13)."
    );
}

// ====================================================================
// 5. TESTES DE AUTOPEÇAS (Lei nº 10.485/2002, Art. 3º)
// ====================================================================

#[test]
fn test_discriminacao_autopecas_vs_genericos() {
    // Bomba de combustível veicular (NCM 8413.30.10) - Autopeça legítima (Anexo I)
    assert!(
        base_legal_de_incidencia_monofasica(84133010, "").is_some(),
        "FALHA: Bomba de combustível automotiva (84133010) deve ser monofásica. Legislação: Lei nº 10.485/2002, Art. 3º, Anexo I."
    );

    // Bomba d'água centrífuga industrial (NCM 8413.70.10) - Fora da lista do Anexo I
    assert_eq!(
        base_legal_de_incidencia_monofasica(84137010, ""),
        None,
        "FALHA: Bombas d'água genéricas industriais (84137010) não pertencem ao regime monofásico de autopeças. Legislação: Lei nº 10.485/2002, Art. 3º (somente as subposições indicadas no Anexo I e II são monofásicas)."
    );

    // Aparelhos de ar-condicionado de uso veicular (NCM 8415.20.10) - Autopeça (Anexo I)
    assert!(
        base_legal_de_incidencia_monofasica(84152010, "").is_some(),
        "FALHA: Ar-condicionado veicular (84152010) deve ser monofásico. Legislação: Lei nº 10.485/2002, Art. 3º, Anexo I."
    );

    // Aparelhos de ar-condicionado de parede/split comum (NCM 8415.10.11) - Não listado como autopeça
    assert_eq!(
        base_legal_de_incidencia_monofasica(84151011, ""),
        None,
        "FALHA: Ar-condicionado split residencial (84151011) não é autopeça. Legislação: Lei nº 10.485/2002, Art. 3º."
    );
}

#[test]
fn test_maquinas_agricolas_e_omissao_propositada() {
    // Partes de colheitadeiras e semeadoras (NCMs 8432.90.00 e 8433.90.90)
    // Devem ser capturadas pelo intervalo amplo de máquinas agrícolas (84320000..=84379999 da Seção 6)

    let partes_semeadora = base_legal_de_incidencia_monofasica(84329000, "");
    assert!(
        partes_semeadora.is_some(),
        "FALHA: Partes de semeadoras (84329000) devem ser enquadradas como monofásicas. Legislação: Lei nº 10.485/2002, Art. 1º (abrange toda a posição 84.32)."
    );
    assert!(
        partes_semeadora.unwrap().contains("Art. 1º"),
        "FALHA: Enquadramento de partes de semeadoras deve referenciar o Art. 1º de máquinas agrícolas, e não o Art. 3º de autopeças comuns."
    );

    let partes_colheitadeira = base_legal_de_incidencia_monofasica(84339090, "");
    assert!(
        partes_colheitadeira.is_some(),
        "FALHA: Partes de colheitadeiras (84339090) devem ser enquadradas como monofásicas. Legislação: Lei nº 10.485/2002, Art. 1º (abrange toda a posição 84.33)."
    );
    assert!(
        partes_colheitadeira.unwrap().contains("Art. 1º"),
        "FALHA: Enquadramento de partes de colheitadeiras deve referenciar o Art. 1º de máquinas agrícolas, e não o Art. 3º de autopeças comuns."
    );
}
