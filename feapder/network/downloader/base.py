import abc
from abc import ABC

from feapder.network.response import Response


class Downloader:
    # Whether this downloader manages its own transport defaults (stream/verify/UA)
    # instead of inheriting legacy requests defaults from Request.make_requests_kwargs.
    manages_transport_defaults: bool = False

    def open(self, context=None) -> None:
        """Optional lifecycle hook called when a worker initializes this downloader."""
        pass

    @abc.abstractmethod
    def download(self, request) -> Response:
        """

        Args:
            request: feapder.Request

        Returns: feapder.Response

        """
        raise NotImplementedError

    def close(self, response: Response = None) -> None:
        """Close a specific response when passed, or release downloader resources."""
        if response is not None:
            response.close()


class RenderDownloader(Downloader, ABC):
    def put_back(self, driver):
        """
        释放浏览器对象
        """
        pass

    def close(self, driver):
        """
        关闭浏览器
        """
        pass

    def close_all(self):
        """
        关闭所有浏览器
        """
        pass
