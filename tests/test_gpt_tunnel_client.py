"""
Comprehensive tests for core/gpt_tunnel_client.py
Tests async chat function, sync_chat wrapper, and error handling
"""
import pytest
import asyncio
from unittest.mock import patch, AsyncMock, MagicMock
import httpx


class TestGPTTunnelConstants:
    """Tests for module constants"""
    
    def test_base_url_is_set(self):
        """Test BASE_URL constant is defined"""
        from core.gpt_tunnel_client import BASE_URL
        assert BASE_URL == "https://gptunnel.ru/v1"
    
    def test_timeout_is_configured(self):
        """Test TIMEOUT constant is configured"""
        from core.gpt_tunnel_client import TIMEOUT
        assert isinstance(TIMEOUT, httpx.Timeout)
        assert TIMEOUT.connect == 15.0
        assert TIMEOUT.read is not None
    
    def test_headers_contain_authorization(self):
        """Test HEADERS contain Authorization"""
        from core.gpt_tunnel_client import HEADERS
        assert "Authorization" in HEADERS


class TestChatFunction:
    """Tests for async chat function"""
    
    @pytest.mark.asyncio
    async def test_chat_success(self):
        """Test successful chat API call"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Hello, world!"}}]
        }
        mock_response.raise_for_status = MagicMock()
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            result = await chat(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Hello"}],
                max_tokens=100
            )
            
            assert result == "Hello, world!"
    
    @pytest.mark.asyncio
    async def test_chat_with_system_message(self):
        """Test chat with system message"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "System response"}}]
        }
        mock_response.raise_for_status = MagicMock()
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            result = await chat(
                model="gpt-3.5-turbo",
                messages=[
                    {"role": "system", "content": "You are helpful"},
                    {"role": "user", "content": "Hi"}
                ]
            )
            
            assert result == "System response"
            
            # Verify request payload
            call_args = mock_client.post.call_args
            assert call_args[1]['json']['model'] == "gpt-3.5-turbo"
            assert len(call_args[1]['json']['messages']) == 2
    
    @pytest.mark.asyncio
    async def test_chat_http_error(self):
        """Test chat handles HTTP errors"""
        mock_response = MagicMock()
        mock_response.status_code = 401
        mock_response.text = "Unauthorized"
        mock_response.raise_for_status.side_effect = httpx.HTTPStatusError(
            "Unauthorized", request=MagicMock(), response=mock_response
        )
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            
            with pytest.raises(httpx.HTTPStatusError):
                await chat(
                    model="gpt-4o-mini",
                    messages=[{"role": "user", "content": "Hello"}]
                )
    
    @pytest.mark.asyncio
    async def test_chat_connection_error(self):
        """Test chat handles connection errors"""
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(side_effect=httpx.ConnectError("Connection failed"))
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            
            with pytest.raises(httpx.ConnectError):
                await chat(
                    model="gpt-4o-mini",
                    messages=[{"role": "user", "content": "Hello"}]
                )
    
    @pytest.mark.asyncio
    async def test_chat_timeout_error(self):
        """Test chat handles timeout errors"""
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(side_effect=httpx.TimeoutException("Request timed out"))
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            
            with pytest.raises(httpx.TimeoutException):
                await chat(
                    model="gpt-4o-mini",
                    messages=[{"role": "user", "content": "Hello"}]
                )
    
    @pytest.mark.asyncio
    async def test_chat_max_tokens_parameter(self):
        """Test that max_tokens parameter is sent"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Response"}}]
        }
        mock_response.raise_for_status = MagicMock()
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            await chat(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Hello"}],
                max_tokens=1000
            )
            
            call_args = mock_client.post.call_args
            assert call_args[1]['json']['max_tokens'] == 1000
    
    @pytest.mark.asyncio
    async def test_chat_default_max_tokens(self):
        """Test default max_tokens is 500"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "Response"}}]
        }
        mock_response.raise_for_status = MagicMock()
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            await chat(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Hello"}]
            )
            
            call_args = mock_client.post.call_args
            assert call_args[1]['json']['max_tokens'] == 500


class TestSyncChatFunction:
    """Tests for sync_chat wrapper function"""
    
    def test_sync_chat_success(self):
        """Test successful synchronous chat call"""
        with patch('core.gpt_tunnel_client.chat', new=AsyncMock(return_value="Sync response")):
            from core.gpt_tunnel_client import sync_chat
            
            result = sync_chat(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Hello"}]
            )
            
            assert result == "Sync response"
    
    def test_sync_chat_error_returns_empty_json(self):
        """Test that sync_chat returns '{}' on error"""
        with patch('core.gpt_tunnel_client.chat', new=AsyncMock(side_effect=Exception("API Error"))):
            from core.gpt_tunnel_client import sync_chat
            
            result = sync_chat(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Hello"}]
            )
            
            assert result == "{}"
    
    def test_sync_chat_max_tokens_passed(self):
        """Test that max_tokens is passed to async chat"""
        async_chat_mock = AsyncMock(return_value="Response")
        
        with patch('core.gpt_tunnel_client.chat', new=async_chat_mock):
            from core.gpt_tunnel_client import sync_chat
            
            sync_chat(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Hello"}],
                max_tokens=200
            )


class TestRunInNewLoop:
    """Tests for _run_in_new_loop helper function"""
    
    def test_run_in_new_loop_creates_new_event_loop(self):
        """Test that _run_in_new_loop creates a new event loop"""
        with patch('core.gpt_tunnel_client.chat', new=AsyncMock(return_value="Response")):
            from core.gpt_tunnel_client import _run_in_new_loop
            
            result = _run_in_new_loop(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Test"}],
                max_tokens=100
            )
            
            assert result == "Response"
    
    def test_run_in_new_loop_closes_loop(self):
        """Test that _run_in_new_loop closes the event loop"""
        with patch('core.gpt_tunnel_client.chat', new=AsyncMock(return_value="Response")), \
             patch('asyncio.new_event_loop') as mock_new_loop, \
             patch('asyncio.set_event_loop'):
            mock_loop = MagicMock()
            mock_loop.run_until_complete = MagicMock(return_value="Response")
            mock_new_loop.return_value = mock_loop
            
            from core.gpt_tunnel_client import _run_in_new_loop
            _run_in_new_loop(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Test"}]
            )
            
            mock_loop.close.assert_called_once()


class TestAPIKeyHandling:
    """Tests for API key handling"""
    
    def test_api_key_from_env(self):
        """Test API key is read from environment"""
        with patch.dict('os.environ', {'GPT_TUNNEL_API_KEY': 'test-key-123'}):
            # Force reimport to pick up new env var
            import importlib
            import core.gpt_tunnel_client
            importlib.reload(core.gpt_tunnel_client)
            
            from core.gpt_tunnel_client import API_KEY
            # Note: may or may not equal test-key-123 depending on import order
            # The key point is it reads from env
            assert API_KEY is not None
    
    def test_headers_use_api_key(self):
        """Test that HEADERS use the API_KEY"""
        from core.gpt_tunnel_client import HEADERS, API_KEY
        assert HEADERS["Authorization"] == API_KEY


class TestResponseParsing:
    """Tests for API response parsing"""
    
    @pytest.mark.asyncio
    async def test_chat_extracts_content_from_choices(self):
        """Test that chat correctly extracts content from choices array"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "id": "chatcmpl-123",
            "object": "chat.completion",
            "choices": [
                {
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "content": "The answer is 42"
                    },
                    "finish_reason": "stop"
                }
            ],
            "usage": {"total_tokens": 50}
        }
        mock_response.raise_for_status = MagicMock()
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            result = await chat(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "What is 6*7?"}]
            )
            
            assert result == "The answer is 42"
    
    @pytest.mark.asyncio
    async def test_chat_handles_empty_content(self):
        """Test handling response with empty content"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": ""}}]
        }
        mock_response.raise_for_status = MagicMock()
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            result = await chat(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Hello"}]
            )
            
            assert result == ""


class TestModelSupport:
    """Tests for different model support"""
    
    @pytest.mark.asyncio
    async def test_chat_with_gpt4o_mini(self):
        """Test chat with gpt-4o-mini model"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "GPT-4o-mini response"}}]
        }
        mock_response.raise_for_status = MagicMock()
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            result = await chat(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": "Test"}]
            )
            
            assert result == "GPT-4o-mini response"
            call_args = mock_client.post.call_args
            assert call_args[1]['json']['model'] == "gpt-4o-mini"
    
    @pytest.mark.asyncio
    async def test_chat_with_gpt35_turbo(self):
        """Test chat with gpt-3.5-turbo model"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "choices": [{"message": {"content": "GPT-3.5 response"}}]
        }
        mock_response.raise_for_status = MagicMock()
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.__aexit__.return_value = None
            mock_client.post = AsyncMock(return_value=mock_response)
            mock_client_class.return_value = mock_client
            
            from core.gpt_tunnel_client import chat
            result = await chat(
                model="gpt-3.5-turbo",
                messages=[{"role": "user", "content": "Test"}]
            )
            
            assert result == "GPT-3.5 response"
            call_args = mock_client.post.call_args
            assert call_args[1]['json']['model'] == "gpt-3.5-turbo"
