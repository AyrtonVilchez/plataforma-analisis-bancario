import logging


def configure_logging(
    level: int = logging.INFO,
    log_format: str = (
        "%(asctime)s | %(levelname)s | "
        "%(name)s | %(message)s"
    ),
    date_format: str = "%Y-%m-%d %H:%M:%S"
) -> None:
    """
    Configura el logging centralizado del proyecto.
    """

    logging.basicConfig(
        level=level,
        format=log_format,
        datefmt=date_format,
        force=True
    )

    logger = logging.getLogger(__name__)
    logger.info("Logging configured successfully")