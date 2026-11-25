from importlib.metadata import version


def test_package_is_installable():
    import quake_pipeline

    assert quake_pipeline.__name__ == "quake_pipeline"
    assert version("quake_pipeline")
