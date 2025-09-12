<?php

declare(strict_types=1);

namespace PhpMcp\Client\Contracts;

interface MessageIdGeneratorInterface
{
    public function generate(): string;
}