from cloudrift.functions.base import FunctionBackend, InvokeResult


def get_functions(provider: str, **kwargs) -> FunctionBackend:
    """Factory to instantiate a serverless function invocation backend.

    Args:
        provider: ``"aws_lambda"``, or ``"local"`` (a ``module:callable`` run in
            a subprocess per invocation; no extra needed — for dev/tests).
        **kwargs: Provider-specific config. The AWS factory routes to the
            ``from_*`` classmethod based on which credential keys are present.

    Examples:
        get_functions("aws_lambda", region="us-east-1")  # IAM/env
        get_functions("aws_lambda", aws_access_key_id="AKIA...",
                      aws_secret_access_key="...", region="us-east-1")
        get_functions("aws_lambda", profile_name="dev", region="us-east-1")
        get_functions("local", handler="mypkg.handler:handle")
    """
    if provider == "aws_lambda":
        from cloudrift.functions.aws_lambda import AWSLambdaBackend

        if "aws_access_key_id" in kwargs:
            return AWSLambdaBackend.from_access_key(**kwargs)
        if "profile_name" in kwargs:
            return AWSLambdaBackend.from_profile(**kwargs)
        return AWSLambdaBackend.from_iam_role(**kwargs)

    if provider == "local":
        from cloudrift.functions.local import LocalFunctionBackend

        return LocalFunctionBackend(**kwargs)

    raise ValueError(f"Unknown functions provider: {provider!r}. Choose 'aws_lambda' or 'local'.")


__all__ = ["FunctionBackend", "InvokeResult", "get_functions"]
