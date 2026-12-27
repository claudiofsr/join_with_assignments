use super::*;
use std::error::Error;

#[test]
/// `cargo test -- --show-output teste_remove_null_columns`
fn teste_remove_null_columns() -> Result<(), Box<dyn Error>> {
    let dataframe: DataFrame = df!(
        "integers"  => &[1, 2, 3, 4],
        "options A" => [None::<u32>, None, None, None],
        "float64"   => [23.654, 0.319, 10.0049, -3.41501],
        "options B" => [None::<u32>, None, None, None],
        "options C" => [Some(28), Some(300), None, Some(2)],
        "options D" => [None::<u32>, None, None, None],
    )?;

    println!("dataframe: {dataframe}\n");

    let df_clean: DataFrame = remove_null_columns(Frame::Data(dataframe))?;

    println!("df_clean: {df_clean}\n");

    assert_eq!(
        df_clean,
        df!(
            "integers"  => &[1, 2, 3, 4],
            "float64"   => [23.654, 0.319, 10.0049, -3.41501],
            "options C" => [Some(28), Some(300), None, Some(2)],
        )?
    );

    Ok(())
}
