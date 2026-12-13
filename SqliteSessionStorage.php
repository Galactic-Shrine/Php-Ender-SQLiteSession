<?php

declare(strict_types=1);

namespace GalacticShrine\Ender\Bridge\SQLiteSession;

use GalacticShrine\Translation\Contracts\ExceptionMessages;
use GalacticShrine\Ender\Session\Exception\SessionConflictException;
use GalacticShrine\Ender\Session\SessionRecord;
use GalacticShrine\Ender\Session\Storage\VersionedSessionStorageInterface;
use JsonException;
use PDO;
use RuntimeException;
use Throwable;

/** SQLite persistence with optimistic concurrency protection; single-host use only. */
final class SqliteSessionStorage implements VersionedSessionStorageInterface
{
    public function __construct(private readonly PDO $Database)
    {
        if ($Database->getAttribute(PDO::ATTR_DRIVER_NAME) !== 'sqlite') {
            throw ExceptionMessages::Attach(
                new \InvalidArgumentException('SQLite PDO connection required.'),
                'ender.session.storage_incompatible',
            );
        }
        $Database->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        $Database->exec('PRAGMA busy_timeout = 5000');
        $Database->exec('CREATE TABLE IF NOT EXISTS ender_sessions (
            id TEXT PRIMARY KEY NOT NULL,
            data TEXT NOT NULL,
            expires_at INTEGER NOT NULL,
            revision INTEGER NOT NULL CHECK (revision > 0)
        )');
        $Database->exec('CREATE INDEX IF NOT EXISTS idx_ender_sessions_expires ON ender_sessions(expires_at)');
    }

    public function Read(string $Id): ?SessionRecord
    {
        $Statement = $this->Database->prepare('SELECT data, expires_at, revision FROM ender_sessions WHERE id = :id');
        $Statement->execute(['id' => $Id]);
        $Row = $Statement->fetch(PDO::FETCH_ASSOC);
        $Statement->closeCursor();
        if ($Row === false) { return null; }
        try { $Values = json_decode($Row['data'], true, 32, JSON_THROW_ON_ERROR); }
        catch (JsonException $Error) {
            throw ExceptionMessages::Attach(
                new RuntimeException('Corrupted stored session.', 0, $Error),
                'ender.session.stored_record_invalid',
            );
        }
        if (!is_array($Values) || (array_is_list($Values) && $Values !== [])) {
            throw ExceptionMessages::Attach(
                new RuntimeException('Invalid persisted session values.'),
                'ender.session.stored_record_invalid',
            );
        }
        return new SessionRecord($Id, $Values, (int) $Row['expires_at'], (int) $Row['revision']);
    }

    /** Unconditional write is for the storage contract only; SessionManager uses CAS. */
    public function Write(SessionRecord $Record): void
    {
        $Encoded = $this->Encode($Record->Values);
        $Statement = $this->Database->prepare('INSERT INTO ender_sessions(id, data, expires_at, revision)
            VALUES (:id, :data, :expires, 1)
            ON CONFLICT(id) DO UPDATE SET data=excluded.data, expires_at=excluded.expires_at,
              revision=ender_sessions.revision+1');
        $Statement->execute(['id' => $Record->Id, 'data' => $Encoded, 'expires' => $Record->ExpiresAt]);
    }

    public function WriteIfUnchanged(SessionRecord $Record, ?int $ExpectedRevision): int
    {
        if ($ExpectedRevision !== null && $ExpectedRevision < 1) {
            throw ExceptionMessages::Attach(
                new \InvalidArgumentException('Expected revision must be positive.'),
                'ender.session.expected_revision_invalid',
            );
        }
        if ($this->Database->inTransaction()) {
            throw ExceptionMessages::Attach(
                new \LogicException('Session storage manages its own SQLite transactions.'),
                'ender.session.storage_busy',
            );
        }
        $Encoded = $this->Encode($Record->Values);
        $this->Database->exec('BEGIN IMMEDIATE');
        try {
            if ($ExpectedRevision === null) {
                $Check = $this->Database->prepare('SELECT revision FROM ender_sessions WHERE id = :id');
                $Check->execute(['id' => $Record->Id]);
                $Exists = $Check->fetchColumn() !== false;
                $Check->closeCursor();
                if ($Exists) { throw new SessionConflictException(); }
                $Insert = $this->Database->prepare('INSERT INTO ender_sessions(id, data, expires_at, revision)
                    VALUES (:id, :data, :expires, 1)');
                $Insert->execute(['id' => $Record->Id, 'data' => $Encoded, 'expires' => $Record->ExpiresAt]);
                $Revision = 1;
            } else {
                $Update = $this->Database->prepare('UPDATE ender_sessions SET data = :data,
                    expires_at = :expires, revision = revision + 1 WHERE id = :id AND revision = :previous');
                $Update->execute(['data' => $Encoded, 'expires' => $Record->ExpiresAt,
                    'id' => $Record->Id, 'previous' => $ExpectedRevision]);
                if ($Update->rowCount() !== 1) { throw new SessionConflictException(); }
                $Revision = $ExpectedRevision + 1;
            }
            $this->Database->commit();
            return $Revision;
        } catch (Throwable $Error) {
            if ($this->Database->inTransaction()) { $this->Database->rollBack(); }
            throw $Error;
        }
    }

    public function Delete(string $Id): void
    {
        $Statement = $this->Database->prepare('DELETE FROM ender_sessions WHERE id = :id');
        $Statement->execute(['id' => $Id]);
    }

    /** Maintenance task: remove expired records and return the number removed. */
    public function PruneExpired(int $Now): int
    {
        $Statement = $this->Database->prepare('DELETE FROM ender_sessions WHERE expires_at <= :now');
        $Statement->execute(['now' => $Now]);
        return $Statement->rowCount();
    }

    /** @param array<string,mixed> $Values */
    private function Encode(array $Values): string
    {
        try { return json_encode($Values, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE, 32); }
        catch (JsonException $Error) {
            throw ExceptionMessages::Attach(
                new RuntimeException('Invalid session data.', 0, $Error),
                'ender.session.data_invalid',
            );
        }
    }
}
