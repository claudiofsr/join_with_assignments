use super::*;
use crate::Side::{Left, Middle, Right};

// cargo test -- --help
// cargo test -- --nocapture
// cargo test -- --show-output

#[test]
/// `cargo test -- --show-output column_names`
fn column_names() {
    let cols: Vec<MyColumn> = MyColumn::get_columns();

    let names_left: Vec<&str> = cols.get_names(Left);
    println!("names_left: {names_left:#?}");

    let names_right: Vec<&str> = cols.get_names(Right);
    println!("names_right: {names_right:#?}");
}

#[test]
/// `cargo test -- --show-output  column_hash`
fn column_hash() {
    let hash = MyColumn::get_columns().get_hash();
    println!("hash: {hash:#?}");

    assert_eq!(hash[&(Left, "chave")], "Chave do Documento");
    assert_eq!(
        hash[&(Right, "chave")],
        "Chave da Nota Fiscal Eletrônica : NF Item (Todos)"
    );
}

#[test]
/// `cargo test -- --show-output sort_names`
fn sort_names() {
    println!("Not sorted:");

    for (key, value) in KEY_NAME.iter() {
        let k = format!("{key:?}");
        println!("key: {k:32} ; value: {value}");
    }

    println!("\nSorted:");

    let mut hash_vec: Vec<((Side, &str), &str)> = KEY_NAME.clone().into_iter().collect();

    hash_vec.sort_by_key(|tuple| (tuple.0.0, tuple.0.1, tuple.1));

    for (key, value) in &hash_vec {
        let k = format!("{key:?}");
        println!("key: {k:32} ; value: {value}");
    }

    let columns_len = KEY_NAME.len();
    println!("KEY_NAME_len: {columns_len}");

    assert_eq!(
        KEY_NAME[&(Left, "efd_arquivo")],
        "Arquivo da EFD Contribuições"
    );
    assert_eq!(
        KEY_NAME[&(Middle, "glosar")],
        "Glosar Base de Cálculo de PIS/PASEP e COFINS"
    );
    assert_eq!(KEY_NAME[&(Left, "chave")], "Chave do Documento");
    assert_eq!(
        KEY_NAME[&(Right, "chave")],
        "Chave da Nota Fiscal Eletrônica : NF Item (Todos)"
    );
    assert_eq!(KEY_NAME[&(Left, "count_lines")], "Linhas EFD");
    assert_eq!(KEY_NAME[&(Right, "count_lines")], "Linhas NFE");
    assert_eq!(KEY_NAME.get(&(Right, "count_lines")), Some(&"Linhas NFE"));
    assert_eq!(columns_len, 44 + 2 + 64);
}

#[test]
/// `cargo test -- --show-output get_column_from_hash`
fn get_column_from_hash() {
    assert_eq!(coluna(Left, "efd_arquivo"), "Arquivo da EFD Contribuições");
    assert_eq!(
        coluna(Middle, "glosar"),
        "Glosar Base de Cálculo de PIS/PASEP e COFINS"
    );
    assert_eq!(coluna(Left, "chave"), "Chave do Documento");
    assert_eq!(
        coluna(Right, "chave"),
        "Chave da Nota Fiscal Eletrônica : NF Item (Todos)"
    );
    assert_eq!(coluna(Left, "count_lines"), "Linhas EFD");
    assert_eq!(coluna(Right, "count_lines"), "Linhas NFE");
}
