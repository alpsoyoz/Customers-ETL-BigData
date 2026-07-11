def create_dim_customer(df):
    dim_customer = df.select(
        "Customer Id", "First Name", "Last Name", "Company",
        "City", "Country", "country_iso3", "Phone 1", "Phone 2", "Email",
        "Subscription Date", "Website"
    )
    return dim_customer
