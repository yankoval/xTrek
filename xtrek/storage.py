import os
import json
import boto3
import fnmatch
import logging
from pathlib import Path
from urllib.parse import urlparse, urlencode
import shutil
import hashlib
import tempfile
from contextlib import closing, contextmanager
import sqlite3
from botocore.exceptions import ClientError
from botocore.config import Config
from .token_runtime import current_runtime, checkpoint

logger = logging.getLogger(__name__)


def save_report_progress(storage, path, value, config):
    """Serialize readiness and completion across receipt handlers for this report."""
    with storage.report_check_lock(path, config):
        current = storage.get_tags(path).get('check')
        if current == 'finished' or current == value:
            return current
        storage.set_tags(path, {'check': value})
        if storage.get_tags(path).get('check') != value:
            raise RuntimeError(f"Report check={value} was not saved for {path}")
        return value


class BaseStorage:
    def list_files(self, path, pattern):
        pass
    def download(self, remote_path, local_path):
        pass
    def upload(self, local_path, remote_path):
        pass
    def mark_processing(self, path):
        pass
    def mark_finished(self, path, delete_source=False):
        pass
    def mark_error(self, path):
        pass
    def exists(self, path):
        pass
    def read_text(self, path):
        pass
    def write_text(self, path, text):
        pass
    def delete(self, path):
        pass
    def set_tags(self, path, tags):
        pass
    def get_tags(self, path):
        pass
    def acquire_lock(self, path, content=''):
        pass
    def release_lock(self, path):
        pass

class LocalStorage(BaseStorage):
    @contextmanager
    def report_check_lock(self, path, config):
        # A separate SQLite file per report gives local processes an OS-backed
        # lock on Windows and POSIX, released even when the process exits.
        with closing(sqlite3.connect(str(path) + '.check-lock')) as lock:
            lock.execute('BEGIN IMMEDIATE')
            yield

    def read_lock_object(self, path):
        try:
            text = Path(path).read_text(encoding='utf-8')
        except FileNotFoundError:
            return None
        return text, hashlib.sha256(text.encode()).hexdigest()

    def write_lock_object(self, path, content, etag):
        # Linux/macOS local test stores: serialize CAS, then publish by rename.
        # Never use this local store to coordinate independent production hosts.
        import fcntl
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        with open(str(target) + '.cas', 'a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            old = self.read_lock_object(path)
            if (old[1] if old else None) != etag:
                return None
            with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8',
                                             dir=target.parent, delete=False) as output:
                output.write(content)
                output.flush()
                os.fsync(output.fileno())
                temporary = output.name
            try:
                os.replace(temporary, target)
            finally:
                if os.path.exists(temporary):
                    os.unlink(temporary)
            return hashlib.sha256(content.encode()).hexdigest()

    def list_files(self, path, pattern):
        p = Path(path)
        if not p.exists():
            return []
        return [str(f) for f in p.glob(pattern) if f.is_file() and f.suffix == '.json']

    def download(self, remote_path, local_path):
        if str(remote_path) != str(local_path):
            shutil.copy2(remote_path, local_path)
        return local_path

    def upload(self, local_path, remote_path):
        if str(local_path) != str(remote_path):
            Path(remote_path).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(local_path, remote_path)

    def _rename_with_tags(self, old_path, new_path):
        old_p = Path(old_path)
        new_p = Path(new_path)
        old_p.rename(new_p)

        old_tags = old_p.parent / (old_p.name + '.tags')
        new_tags = new_p.parent / (new_p.name + '.tags')
        if old_tags.exists():
            if new_tags.exists():
                new_tags.unlink()
            old_tags.rename(new_tags)

    def mark_processing(self, path):
        p = Path(path)
        processing_path = p.with_suffix('.processing')
        self._rename_with_tags(path, processing_path)
        return str(processing_path)

    def mark_finished(self, path, delete_source=False):
        p = Path(path)
        if delete_source:
            tags_path = p.parent / (p.name + '.tags')
            if tags_path.exists():
                tags_path.unlink()
            p.unlink()
            return None
        else:
            finished_path = p.with_suffix('.finished')
            self._rename_with_tags(path, finished_path)
            return str(finished_path)

    def mark_error(self, path):
        p = Path(path)
        error_path = p.with_suffix('.error')
        self._rename_with_tags(path, error_path)
        return str(error_path)

    def exists(self, path):
        return Path(path).exists()

    def read_text(self, path):
        with open(path, 'r', encoding='utf-8-sig') as f:
            return f.read()

    def write_text(self, path, text):
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(text, bytes):
            with open(p, 'wb') as f:
                f.write(text)
        else:
            with open(p, 'w', encoding='utf-8') as f:
                f.write(text)

    def delete(self, path):
        p = Path(path)
        if p.exists():
            tags_path = p.parent / (p.name + '.tags')
            if tags_path.exists():
                tags_path.unlink()
            p.unlink()

    def set_tags(self, path, tags):
        p = Path(path)
        tags_path = p.parent / (p.name + '.tags')
        current_tags = self.get_tags(path)
        current_tags.update(tags)
        with open(tags_path, 'w', encoding='utf-8') as f:
            json.dump(current_tags, f, ensure_ascii=False, indent=2)

        if 'bufferStatus' in tags:
            new_path = p.with_suffix('.' + tags['bufferStatus'])
            if p.exists():
                self._rename_with_tags(path, new_path)
                return str(new_path)
        return path

    def get_tags(self, path):
        p = Path(path)
        tags = {}
        # Имитация тегов по расширению для обратной совместимости
        if p.suffix == '.processing':
            tags['status'] = 'processing'
        elif p.suffix == '.finished':
            tags['status'] = 'finished'
        elif p.suffix == '.error':
            tags['status'] = 'error'

        tags_path = p.parent / (p.name + '.tags')
        if tags_path.exists():
            try:
                with open(tags_path, 'r', encoding='utf-8') as f:
                    file_tags = json.load(f)
                    tags.update(file_tags)
            except Exception as e:
                logger.error(f"Error reading tags file {tags_path}: {e}")
        return tags

    def acquire_lock(self, path, content=''):
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        try:
            with open(p, 'x', encoding='utf-8') as f:
                f.write(str(content))
            return True
        except FileExistsError:
            return False

    def release_lock(self, path):
        p = Path(path)
        try:
            p.unlink()
        except FileNotFoundError:
            pass
        return path

class S3Storage(BaseStorage):
    @contextmanager
    def report_check_lock(self, path, config):
        from .operation_state import OperationState

        root = config.get('operation_state_path')
        if not root or not root.startswith('s3://'):
            bucket, _ = self._parse_s3_url(path)
            root = f's3://{bucket}/.xtrek-state'
        guard = OperationState(self, root, 'report-check-tag', path)
        guard.acquire()
        try:
            yield
        finally:
            guard.release_safe()

    def upload_once(self, local_path, remote_path):
        from .operation_state import OperationConflict
        bucket, key = self._parse_s3_url(remote_path)
        content = Path(local_path).read_bytes()
        try:
            self.s3.put_object(Bucket=bucket, Key=key, Body=content, IfNoneMatch='*')
        except ClientError as exc:
            if exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode') != 412:
                raise
            response = self.s3.get_object(Bucket=bucket, Key=key)
            try:
                if response['Body'].read() != content:
                    raise OperationConflict('Existing immutable file differs: ' + remote_path)
            finally:
                response['Body'].close()

    def __init__(self, s3_config):
        options = {'config': Config(connect_timeout=5, read_timeout=10,
                                   retries={'mode': 'standard', 'total_max_attempts': 2})}
        self.s3 = boto3.client(
            's3',
            endpoint_url=s3_config.get('endpoint_url', 'https://storage.yandexcloud.net'),
            aws_access_key_id=s3_config.get('aws_access_key_id'),
            aws_secret_access_key=s3_config.get('aws_secret_access_key'),
            region_name=s3_config.get('region_name', 'ru-central1'),
            **options
        )

    def _parse_s3_url(self, url):
        parsed = urlparse(str(url))
        bucket = parsed.netloc
        key = parsed.path.lstrip('/')
        return bucket, key

    def list_files(self, path, pattern, *, include_processed=False, required=False):
        bucket, prefix = self._parse_s3_url(path)
        if prefix and not prefix.endswith('/'):
            prefix += '/'

        files = []
        try:
            paginator = self.s3.get_paginator('list_objects_v2')
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                if 'Contents' in page:
                    for obj in page['Contents']:
                        key = obj['Key']
                        # Фильтруем по паттерну (только имя файла)
                        filename = os.path.basename(key)
                        if fnmatch.fnmatch(filename, pattern):
                            # Проверяем теги
                            if include_processed or not self._is_processed(bucket, key):
                                files.append(f"s3://{bucket}/{key}")
        except Exception as e:
            logger.error(f"Error listing S3 files: {e}")
            if required:
                raise
        return files

    def _is_processed(self, bucket, key):
        try:
            response = self.s3.get_object_tagging(Bucket=bucket, Key=key)
            tags = {t['Key']: t['Value'] for t in response.get('TagSet', [])}
            return 'status' in tags and tags['status'] in ['processing', 'finished', 'error']
        except Exception:
            return False

    def download(self, remote_path, local_path):
        bucket, key = self._parse_s3_url(remote_path)
        Path(local_path).parent.mkdir(parents=True, exist_ok=True)
        if current_runtime() is not None:
            checkpoint()
            response = self.s3.get_object(Bucket=bucket, Key=key)
            try:
                Path(local_path).write_bytes(response['Body'].read())
            finally:
                response['Body'].close()
            return local_path
        self.s3.download_file(bucket, key, str(local_path))
        return local_path

    def upload(self, local_path, remote_path):
        bucket, key = self._parse_s3_url(remote_path)
        if current_runtime() is not None:
            checkpoint()
            # No background transfer threads may outlive the writer lock.
            self.s3.put_object(Bucket=bucket, Key=key, Body=Path(local_path).read_bytes())
            return
        self.s3.upload_file(str(local_path), bucket, key)

    def read_lock_object(self, path):
        bucket, key = self._parse_s3_url(path)
        try:
            result = self.s3.get_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            if exc.response.get('Error', {}).get('Code') in {'NoSuchKey', '404'}:
                return None
            raise
        try:
            return result['Body'].read().decode('utf-8'), result['ETag']
        finally:
            result['Body'].close()

    def write_lock_object(self, path, content, etag, *, tags=None):
        bucket, key = self._parse_s3_url(path)
        condition = {'IfNoneMatch': '*'} if etag is None else {'IfMatch': etag}
        if tags:
            condition['Tagging'] = urlencode(tags)
        try:
            return self.s3.put_object(Bucket=bucket, Key=key,
                                      Body=content.encode('utf-8'), **condition)['ETag']
        except ClientError as exc:
            if exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode') == 412:
                return None
            raise

    def mark_processing(self, path):
        bucket, key = self._parse_s3_url(path)
        self.s3.put_object_tagging(
            Bucket=bucket,
            Key=key,
            Tagging={'TagSet': [{'Key': 'status', 'Value': 'processing'}]}
        )
        return path

    def mark_finished(self, path, delete_source=False):
        bucket, key = self._parse_s3_url(path)
        if delete_source:
            self.s3.delete_object(Bucket=bucket, Key=key)
            return None
        else:
            self.s3.put_object_tagging(
                Bucket=bucket,
                Key=key,
                Tagging={'TagSet': [{'Key': 'status', 'Value': 'finished'}]}
            )
            return path

    def mark_error(self, path):
        bucket, key = self._parse_s3_url(path)
        self.s3.put_object_tagging(
            Bucket=bucket,
            Key=key,
            Tagging={'TagSet': [{'Key': 'status', 'Value': 'error'}]}
        )
        return path

    def exists(self, path):
        bucket, key = self._parse_s3_url(path)
        try:
            self.s3.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError as exc:
            if exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode') == 404:
                return False
            raise

    def read_text(self, path):
        bucket, key = self._parse_s3_url(path)
        response = self.s3.get_object(Bucket=bucket, Key=key)
        return response['Body'].read().decode('utf-8-sig')

    def write_text(self, path, text):
        bucket, key = self._parse_s3_url(path)
        body = text if isinstance(text, bytes) else text.encode('utf-8')
        self.s3.put_object(Bucket=bucket, Key=key, Body=body)

    def delete(self, path):
        bucket, key = self._parse_s3_url(path)
        self.s3.delete_object(Bucket=bucket, Key=key)

    def set_tags(self, path, tags):
        bucket, key = self._parse_s3_url(path)
        # Получаем текущие теги, чтобы не перезаписать их полностью, а обновить
        current_tags = self.get_tags(path)
        current_tags.update(tags)

        tag_set = [{'Key': k, 'Value': str(v)} for k, v in current_tags.items()]
        try:
            self.s3.put_object_tagging(
                Bucket=bucket,
                Key=key,
                Tagging={'TagSet': tag_set}
            )
        except Exception as e:
            logger.error(f"Error setting S3 tags: {e}")
            raise
        return path

    def get_tags(self, path):
        bucket, key = self._parse_s3_url(path)
        try:
            response = self.s3.get_object_tagging(Bucket=bucket, Key=key)
            return {t['Key']: t['Value'] for t in response.get('TagSet', [])}
        except Exception as e:
            logger.error(f"Error getting S3 tags: {e}")
            raise

    def acquire_lock(self, path, content=''):
        bucket, key = self._parse_s3_url(path)
        try:
            self.s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=str(content).encode('utf-8'),
                IfNoneMatch='*',
            )
            return True
        except ClientError as e:
            code = e.response.get('Error', {}).get('Code')
            status = e.response.get('ResponseMetadata', {}).get('HTTPStatusCode')
            if code in {'PreconditionFailed', '412'} or status == 412:
                return False
            logger.error(f"Error acquiring S3 lock {path}: {e}")
            raise

    def release_lock(self, path):
        bucket, key = self._parse_s3_url(path)
        self.s3.delete_object(Bucket=bucket, Key=key)
        return path

def get_storage(path, s3_config=None):
    if str(path).startswith('s3://'):
        return S3Storage(s3_config or {})
    return LocalStorage()
