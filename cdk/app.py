#!/usr/bin/env python3
import aws_cdk as cdk
from lakehouse_stack import LakehouseStack

app = cdk.App()
LakehouseStack(app, "LakehouseStack")
app.synth()
