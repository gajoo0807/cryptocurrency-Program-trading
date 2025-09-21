import click
from dotenv import load_dotenv

# 載入環境變數
load_dotenv()


@click.group()
def cli():
    """OKX Auto Trading CLI"""
    pass


@cli.command()
def hello():
    """最小測試"""
    click.echo("Hello, trader!")


if __name__ == "__main__":
    cli()
